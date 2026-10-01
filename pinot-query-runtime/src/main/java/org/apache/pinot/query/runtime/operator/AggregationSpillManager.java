/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.query.runtime.operator;

import it.unimi.dsi.fastutil.HashCommon;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.datablock.DataBlock;
import org.apache.pinot.common.datablock.DataBlockUtils;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.blocks.SerializedDataBlock;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Manages hash-partitioned aggregation spill files for one operator. The caller must finish reading before calling
/// [#close()], which recursively removes the operator-scoped directory. This class is not thread-safe.
@SuppressWarnings("rawtypes")
public class AggregationSpillManager implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(AggregationSpillManager.class);
  private static final String DIRECTORY_PREFIX = "pinot-aggregation-spill-";
  private static final String SPILL_FILE_PREFIX = "partition-";
  private static final String SPILL_FILE_SUFFIX = ".spill";
  private static final String SPILL_SCOPE = "AggregationSpillManager#spill";
  private static final String RESTORE_SCOPE = "AggregationSpillManager#consumePartition";
  private static final int MAX_ROWS_PER_RECORD = 1024;
  private static final int MAX_BUFFERED_ROWS = 8192;
  private static final Object DISK_BUDGET_LOCK = new Object();
  private static long _processSpillBytes;

  private final int _numPartitions;
  private final Object[] _partitionKey;
  private final DataSchema _spillSchema;
  private final AggregationFunction[] _aggFunctions;
  private final Path _spillDirectory;
  private final long _maxDiskBytes;
  private final long[] _partitionBytes;
  private long _reservedBytes;
  private final FileChannel[] _spillWriters;
  private final ByteBuffer _recordLengthBuffer = ByteBuffer.allocate(Integer.BYTES);

  AggregationSpillManager(int numPartitions, int numGroupKeys, DataSchema spillSchema,
      AggregationFunction[] aggFunctions, Path spillRoot, long maxDiskBytes) {
    _numPartitions = numPartitions;
    _partitionKey = new Object[numGroupKeys];
    _spillSchema = spillSchema;
    _aggFunctions = aggFunctions;
    _maxDiskBytes = maxDiskBytes;
    _partitionBytes = new long[numPartitions];
    _spillWriters = new FileChannel[numPartitions];
    try {
      Files.createDirectories(spillRoot);
      _spillDirectory = Files.createTempDirectory(spillRoot, DIRECTORY_PREFIX);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create aggregation spill directory", e);
    }
  }

  /// Remove only directories owned by aggregation spill. Call at startup before any query uses this instance's
  /// dedicated spill root. The root must not be shared by concurrently running server instances.
  public static void cleanOrphanedSpillFiles(Path spillRoot) {
    if (!Files.exists(spillRoot)) {
      return;
    }
    try (var children = Files.newDirectoryStream(spillRoot, DIRECTORY_PREFIX + "*")) {
      for (Path child : children) {
        if (Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
          FileUtils.deleteDirectory(child.toFile());
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to clean aggregation spill root: " + spillRoot, e);
    }
  }

  SpillResult spill(Iterator<Object[]> rows) {
    List<Object[]>[] partitions = createPartitions();
    int numRows = 0;
    int numBufferedRows = 0;
    long serializedBytes = 0;
    while (rows.hasNext()) {
      QueryThreadContext.checkTerminationAndSampleUsagePeriodically(numRows, SPILL_SCOPE);
      Object[] row = rows.next();
      int partitionId = getPartition(row);
      List<Object[]> partition = partitions[partitionId];
      if (partition == null) {
        partition = new ArrayList<>();
        partitions[partitionId] = partition;
      }
      partition.add(row);
      numRows++;
      numBufferedRows++;
      if (partition.size() == MAX_ROWS_PER_RECORD) {
        serializedBytes += appendPartition(partitionId, partition);
        partition.clear();
        numBufferedRows -= MAX_ROWS_PER_RECORD;
      }
      if (numBufferedRows == MAX_BUFFERED_ROWS) {
        serializedBytes += flushPartitions(partitions);
        numBufferedRows = 0;
      }
    }
    serializedBytes += flushPartitions(partitions);
    return new SpillResult(numRows, serializedBytes);
  }

  boolean hasPartition(int partitionId) {
    return _partitionBytes[partitionId] != 0;
  }

  /// Consumes all records from a partition and deletes its file after the attempt, including when reading or
  /// processing fails.
  void consumePartition(int partitionId, Consumer<MseBlock.Data> consumer) {
    if (!hasPartition(partitionId)) {
      return;
    }
    Path spillFile = getSpillFile(partitionId);

    try (DataInputStream input =
        new DataInputStream(new BufferedInputStream(Files.newInputStream(spillFile)))) {
      _spillWriters[partitionId].close();
      // Read the full amount written, so truncation between records also surfaces as EOF.
      long remainingBytes = _partitionBytes[partitionId];
      int numRecordsRead = 0;
      while (remainingBytes > 0) {
        QueryThreadContext.checkTerminationAndSampleUsagePeriodically(numRecordsRead++, RESTORE_SCOPE);
        int recordLength = input.readInt();
        remainingBytes -= Integer.BYTES;
        if (recordLength <= 0 || recordLength > remainingBytes) {
          throw new IOException("Invalid spill record length " + recordLength + " in: " + spillFile);
        }
        byte[] bytes = new byte[recordLength];
        input.readFully(bytes);
        remainingBytes -= recordLength;
        DataBlock dataBlock = DataBlockUtils.readFrom(ByteBuffer.wrap(bytes));
        consumer.accept(new SerializedDataBlock(dataBlock));
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read aggregation spill partition: " + partitionId, e);
    } finally {
      try {
        Files.deleteIfExists(spillFile);
        releaseSpillBytes(_partitionBytes[partitionId]);
        _partitionBytes[partitionId] = 0;
      } catch (IOException e) {
        LOGGER.warn("Failed to delete consumed aggregation spill partition; close will retry: {}", spillFile, e);
      }
    }
  }

  Path getSpillDirectory() {
    return _spillDirectory;
  }

  @Override
  public void close() {
    IOException failure = null;
    try {
      org.apache.pinot.common.utils.FileUtils.close(_spillWriters);
    } catch (IOException e) {
      failure = e;
    }
    try {
      FileUtils.deleteDirectory(_spillDirectory.toFile());
      releaseSpillBytes(_reservedBytes);
      Arrays.fill(_partitionBytes, 0);
    } catch (IOException e) {
      failure = ExceptionUtils.suppress(e, failure);
    }
    if (failure != null) {
      throw new UncheckedIOException("Failed to clean aggregation spill directory: " + _spillDirectory, failure);
    }
  }

  @SuppressWarnings("unchecked")
  private List<Object[]>[] createPartitions() {
    return new List[_numPartitions];
  }

  private long flushPartitions(List<Object[]>[] partitions) {
    long serializedBytes = 0;
    for (int partitionId = 0; partitionId < _numPartitions; partitionId++) {
      List<Object[]> partition = partitions[partitionId];
      if (partition != null && !partition.isEmpty()) {
        QueryThreadContext.checkTerminationAndSampleUsagePeriodically(partitionId, SPILL_SCOPE);
        serializedBytes += appendPartition(partitionId, partition);
        partition.clear();
      }
    }
    return serializedBytes;
  }

  private int getPartition(Object[] row) {
    // Hash arrays by content. Mix again because HashExchange may already have partitioned on the low bits.
    System.arraycopy(row, 0, _partitionKey, 0, _partitionKey.length);
    return Math.floorMod(HashCommon.mix(Arrays.deepHashCode(_partitionKey)), _numPartitions);
  }

  private long appendPartition(int partitionId, List<Object[]> rows) {
    DataBlock dataBlock = new RowHeapDataBlock(rows, _spillSchema, _aggFunctions).asSerialized().getDataBlock();
    try {
      List<ByteBuffer> buffers = dataBlock.serialize();
      int recordLength = getRecordLength(buffers);
      reserveSpillBytes(partitionId, Integer.BYTES + (long) recordLength);
      FileChannel output = getSpillWriter(partitionId);
      _recordLengthBuffer.clear();
      _recordLengthBuffer.putInt(recordLength).flip();
      writeFully(output, _recordLengthBuffer);
      for (ByteBuffer buffer : buffers) {
        writeFully(output, buffer);
      }
      return Integer.BYTES + (long) recordLength;
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to spill aggregation partition: " + partitionId, e);
    }
  }

  private void reserveSpillBytes(int partitionId, long bytes) {
    synchronized (DISK_BUDGET_LOCK) {
      if (bytes > _maxDiskBytes - _processSpillBytes) {
        throw QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED.asException("Server aggregation spill byte limit exceeded");
      }
      _processSpillBytes += bytes;
      _reservedBytes += bytes;
      _partitionBytes[partitionId] += bytes;
    }
  }

  private void releaseSpillBytes(long bytes) {
    synchronized (DISK_BUDGET_LOCK) {
      _processSpillBytes -= bytes;
      _reservedBytes -= bytes;
    }
  }

  private static int getRecordLength(List<ByteBuffer> buffers) {
    long length = 0;
    for (ByteBuffer buffer : buffers) {
      length += buffer.remaining();
    }
    return Math.toIntExact(length);
  }

  private FileChannel getSpillWriter(int partitionId)
      throws IOException {
    FileChannel writer = _spillWriters[partitionId];
    if (writer != null) {
      return writer;
    }
    writer = FileChannel.open(getSpillFile(partitionId), StandardOpenOption.CREATE, StandardOpenOption.WRITE,
        StandardOpenOption.APPEND);
    _spillWriters[partitionId] = writer;
    return writer;
  }

  private static void writeFully(FileChannel output, ByteBuffer buffer)
      throws IOException {
    while (buffer.hasRemaining()) {
      output.write(buffer);
    }
  }

  private Path getSpillFile(int partitionId) {
    return _spillDirectory.resolve(SPILL_FILE_PREFIX + partitionId + SPILL_FILE_SUFFIX);
  }

  record SpillResult(int rows, long bytes) {
  }
}
