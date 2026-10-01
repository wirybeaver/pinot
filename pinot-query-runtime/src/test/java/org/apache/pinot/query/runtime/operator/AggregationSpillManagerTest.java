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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests the spill store's round-trip, disk budget, and lifecycle contracts using real files.
public class AggregationSpillManagerTest {
  private static final DataSchema SCHEMA =
      new DataSchema(new String[]{"key", "value"}, new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.STRING});
  private Path _root;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _root = Files.createTempDirectory("aggregation-spill-test-");
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(_root.toFile());
  }

  @Test
  public void testRoundTripAcrossSpillRuns() {
    int partitions = 8;
    List<Object[]> rows = new ArrayList<>();
    // One worker after an eight-way integer hash exchange sees only keys with the same low bits.
    for (int key = 0; key < 10_000 * partitions; key += partitions) {
      rows.add(new Object[]{key, "value-" + key});
    }
    List<Object[]> expected = new ArrayList<>(rows);
    expected.addAll(rows.subList(0, 100));
    List<Object[]> actual = new ArrayList<>();
    Path directory;
    try (AggregationSpillManager manager = manager(partitions, Long.MAX_VALUE)) {
      directory = manager.getSpillDirectory();
      assertEquals(manager.spill(rows.iterator()).rows(), rows.size());
      manager.spill(rows.subList(0, 100).iterator());
      int nonEmpty = 0;
      for (int partition = 0; partition < partitions; partition++) {
        if (manager.hasPartition(partition)) {
          nonEmpty++;
        }
        manager.consumePartition(partition, block -> {
          assertTrue(block.getNumRows() <= 1024, "Records must remain bounded");
          actual.addAll(block.asRowHeap().getRows());
        });
        assertFalse(manager.hasPartition(partition));
      }
      assertTrue(nonEmpty > 1, "Spill must redistribute keys within a worker");
    }
    assertFalse(Files.exists(directory));
    Comparator<Object[]> byKey = Comparator.comparingInt(row -> (int) row[0]);
    actual.sort(byKey);
    expected.sort(byKey);
    assertEquals(actual.size(), expected.size());
    for (int row = 0; row < expected.size(); row++) {
      assertEquals(actual.get(row), expected.get(row));
    }
  }

  @Test
  public void testTruncatedPartitionFailsRestore()
      throws IOException {
    try (AggregationSpillManager manager = manager(1, 1024)) {
      manager.spill(List.<Object[]>of(new Object[]{1, "value"}).iterator());
      try (var files = Files.list(manager.getSpillDirectory())) {
        Files.write(files.findFirst().orElseThrow(), new byte[0]);
      }
      expectThrows(UncheckedIOException.class, () -> manager.consumePartition(0, block -> { }));
    }
  }

  @Test
  public void testDiskBudgetIsSharedAndReleased() {
    List<Object[]> rows = List.<Object[]>of(new Object[]{1, "value"});
    try (AggregationSpillManager first = manager(1, 1024)) {
      long bytes = first.spill(rows.iterator()).bytes();
      try (AggregationSpillManager second = manager(1, bytes)) {
        QueryException failure = expectThrows(QueryException.class, () -> second.spill(rows.iterator()));
        assertEquals(failure.getErrorCode(), QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);

        first.consumePartition(0, block -> assertEquals(block.getNumRows(), 1));
        assertEquals(second.spill(rows.iterator()).bytes(), bytes);
      }
    }
  }

  @Test
  public void testCleanupWhenConsumerFails() {
    Path directory;
    try (AggregationSpillManager manager = manager(1, 1024)) {
      directory = manager.getSpillDirectory();
      manager.spill(List.<Object[]>of(new Object[]{1, "value"}).iterator());
      IllegalStateException failure = expectThrows(IllegalStateException.class,
          () -> manager.consumePartition(0, block -> {
            throw new IllegalStateException("consumer failure");
          }));
      assertEquals(failure.getMessage(), "consumer failure");
      assertFalse(manager.hasPartition(0));
    }
    assertFalse(Files.exists(directory));
  }

  @Test
  public void testStartupSweepPreservesUnrelatedFiles()
      throws IOException {
    Path orphan = Files.createDirectory(_root.resolve("pinot-aggregation-spill-orphan"));
    Path unrelated = Files.createFile(_root.resolve("pinot-aggregation-spill-unrelated"));
    Files.createFile(orphan.resolve("partition-0.spill"));
    AggregationSpillManager.cleanOrphanedSpillFiles(_root);
    assertFalse(Files.exists(orphan));
    assertTrue(Files.exists(unrelated));
  }

  private AggregationSpillManager manager(int partitions, long maxDiskBytes) {
    return new AggregationSpillManager(partitions, 1, SCHEMA, new AggregationFunction[0], _root, maxDiskBytes);
  }
}
