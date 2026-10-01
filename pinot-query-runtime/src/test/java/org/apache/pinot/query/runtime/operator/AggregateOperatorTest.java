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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.sql.SqlKind;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AvgAggregationFunction;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.AggregateNode.AggType;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.routing.VirtualServerAddress;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.segment.local.customobject.AvgPair;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.mockito.Mock;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.BOOLEAN;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.BYTES;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.DOUBLE;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.INT;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.OBJECT;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.STRING;
import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.UUID;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertEqualsNoOrder;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;


public class AggregateOperatorTest {
  private AutoCloseable _mocks;
  private Path _spillRoot;
  @Mock
  private MultiStageOperator _input;
  @Mock
  private VirtualServerAddress _serverAddress;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _spillRoot = Files.createTempDirectory("aggregate-operator-spill-");
    _mocks = openMocks(this);
    when(_serverAddress.toString()).thenReturn(new VirtualServerAddress("mock", 80, 0).toString());
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    FileUtils.deleteDirectory(_spillRoot.toFile());
    _mocks.close();
  }

  @Test
  public void shouldHandleUpstreamErrorBlocks() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    when(_input.nextBlock()).thenReturn(ErrorMseBlock.fromException(new Exception("foo!")));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    verify(_input, times(1)).nextBlock();
    assertTrue(block.isError(), "Input errors should propagate immediately");
  }

  @Test
  public void shouldHandleEndOfStreamBlockWithNoOtherInputs() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    when(_input.nextBlock()).thenReturn(SuccessMseBlock.INSTANCE);
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    verify(_input, times(1)).nextBlock();
    assertTrue(block.isEos(), "EOS blocks should propagate");
  }

  @Test
  public void testAggregateSingleInputBlock() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema inSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    when(_input.nextBlock()).thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, 1.0}))
        .thenReturn(SuccessMseBlock.INSTANCE);
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 1.0},
        "Expected two columns (group by key, agg value), agg value is final result");
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testAggregateMultipleInputBlocks() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema inSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    when(_input.nextBlock()).thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, 1.0}, new Object[]{2, 2.0}))
        .thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, 3.0}))
        .thenReturn(SuccessMseBlock.INSTANCE);
    when(_input.calculateStats()).thenReturn(MultiStageQueryStats.emptyStats(0));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 6.0},
        "Expected two columns (group by key, agg value), agg value is final result");
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
    MultiStageQueryStats stats = operator.calculateStats();
    StatMap<AggregateOperator.StatKey> statMap = OperatorTestUtil.getStatMap(AggregateOperator.StatKey.class, stats);
    assertEquals(statMap.getLong(AggregateOperator.StatKey.NUM_GROUPS), 1,
        "Num groups should equal the number of distinct group keys");
  }

  @Test
  public void testGroupBySpillProducesExactResultsAndCleansUp()
      throws IOException {
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 1.0)
        .addRow(2, 2.0)
        .finishBlock()
        .addRow(1, 3.0)
        .addRow(3, 4.0)
        .finishBlock()
        .addRow(2, 5.0)
        .addRow(4, 6.0)
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator =
        getOperator(resultSchema, aggCalls, filterArgs, groupKeys, PlanNode.NodeHint.EMPTY, spillOptions(2));

    List<Object[]> resultRows = drainRows(operator);

    resultRows.sort((left, right) -> Integer.compare((int) left[0], (int) right[0]));
    assertEquals(resultRows.size(), 4);
    assertEquals(resultRows.get(0), new Object[]{1, 4.0});
    assertEquals(resultRows.get(1), new Object[]{2, 7.0});
    assertEquals(resultRows.get(2), new Object[]{3, 4.0});
    assertEquals(resultRows.get(3), new Object[]{4, 6.0});
    assertEquals(spillDirectoryCount(), 0L);

    StatMap<AggregateOperator.StatKey> statMap = operator.copyStatMaps();
    assertEquals(statMap.getLong(AggregateOperator.StatKey.NUM_GROUPS), 4);
    assertEquals(statMap.getLong(AggregateOperator.StatKey.SPILL_COUNT), 3);
    assertEquals(statMap.getLong(AggregateOperator.StatKey.SPILLED_ROWS), 6);
    assertTrue(statMap.getLong(AggregateOperator.StatKey.SPILLED_BYTES) > 0);
  }

  @Test
  public void testByteTriggerSpillsGrowingGroupWithinOneBlock() {
    DataSchema input = new DataSchema(new String[]{"key", "value"}, new ColumnDataType[]{INT, INT});
    BlockListMultiStageOperator.Builder builder = new BlockListMultiStageOperator.Builder(input);
    for (int i = 0; i < 8192; i++) {
      builder.addRow(1, i);
    }
    _input = builder.buildWithEos();
    Map<String, String> options = new HashMap<>(spillOptions(2));
    options.put(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES, "24576");
    DataSchema output = new DataSchema(new String[]{"key", "sum", "distinct"},
        new ColumnDataType[]{INT, DOUBLE, INT});
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    AggregateOperator operator = getOperator(output,
        List.of(getSum(value), new RexExpression.FunctionCall(INT, "DISTINCTCOUNT", List.of(value))),
        List.of(-1, -1), List.of(0), PlanNode.NodeHint.EMPTY, options);

    List<Object[]> rows = drainRows(operator);
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{1, 33550336.0, 8192});
    assertTrue(operator.copyStatMaps().getLong(AggregateOperator.StatKey.SPILL_COUNT) > 1);
  }

  @Test
  public void testSpillMergesArrayKeyAcrossRuns() {
    DataSchema inputSchema = new DataSchema(new String[]{"key", "value"},
        new ColumnDataType[]{ColumnDataType.STRING_ARRAY, DOUBLE});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(new String[]{"a", "b"}, 1.0)
        .finishBlock()
        .addRow(new String[]{"a", "b"}, 2.0)
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"key", "sum"},
        new ColumnDataType[]{ColumnDataType.STRING_ARRAY, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, List.of(getSum(new RexExpression.InputRef(1))),
        List.of(-1), List.of(0), PlanNode.NodeHint.EMPTY, spillOptions(8));

    List<Object[]> rows = drainRows(operator);
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0)[0], new String[]{"a", "b"});
    assertEquals(rows.get(0)[1], 3.0);
  }

  @Test
  public void testDistinctGroupBySpill() {
    DataSchema inputSchema = new DataSchema(new String[]{"group"}, new ColumnDataType[]{INT});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1)
        .finishBlock()
        .addRow(2)
        .finishBlock()
        .addRow(1)
        .buildWithEos();
    AggregateOperator operator =
        getOperator(inputSchema, List.of(), List.of(), List.of(0), PlanNode.NodeHint.EMPTY,
            spillOptions(Server.DEFAULT_MSE_AGGREGATION_SPILL_PARTITIONS));

    List<Object[]> resultRows = drainRows(operator);

    resultRows.sort((left, right) -> Integer.compare((int) left[0], (int) right[0]));
    assertEquals(resultRows.size(), 2);
    assertEquals(resultRows.get(0), new Object[]{1});
    assertEquals(resultRows.get(1), new Object[]{2});
  }

  @Test
  public void testGroupBySpillSupportsCompositeNullKeysAndFilters() {
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(2)));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "subgroup", "arg", "filter"},
        new ColumnDataType[]{INT, STRING, DOUBLE, BOOLEAN});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, null, 1.0, 1)
        .addRow(1, "x", 10.0, 1)
        .finishBlock()
        .addRow(1, null, 2.0, 0)
        .addRow(1, "x", 5.0, 1)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "subgroup", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    AggregateOperator operator =
        getOperator(resultSchema, aggCalls, List.of(3), List.of(0, 1), PlanNode.NodeHint.EMPTY,
            spillOptions(Server.MAX_MSE_AGGREGATION_SPILL_PARTITIONS));

    List<Object[]> resultRows = drainRows(operator);
    resultRows.sort((left, right) -> Boolean.compare(left[1] != null, right[1] != null));
    assertEquals(resultRows.size(), 2);
    assertEquals(resultRows.get(0), new Object[]{1, null, 1.0});
    assertEquals(resultRows.get(1), new Object[]{1, "x", 15.0});
  }

  @Test
  public void testSpillPreservesIntermediateAndFinalAggregationModes() {
    RexExpression.FunctionCall avgCall =
        new RexExpression.FunctionCall(DOUBLE, SqlKind.AVG.name(), List.of(new RexExpression.InputRef(1)));
    Map<String, String> spillOptions = spillOptions(2);
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 1.0)
        .addRow(2, 10.0)
        .finishBlock()
        .addRow(1, 3.0)
        .addRow(2, 20.0)
        .buildWithEos();
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "avg"}, new ColumnDataType[]{INT, OBJECT});

    AggregateOperator leafOperator =
        getOperator(intermediateSchema, List.of(avgCall), List.of(-1), List.of(0), AggType.LEAF, spillOptions);
    _input = new BlockListMultiStageOperator(OperatorTestUtil.getTracingContext(), drainDataBlocks(leafOperator));
    AggregateOperator intermediateOperator =
        getOperator(intermediateSchema, List.of(avgCall), List.of(-1), List.of(0), AggType.INTERMEDIATE, spillOptions);
    _input =
        new BlockListMultiStageOperator(OperatorTestUtil.getTracingContext(), drainDataBlocks(intermediateOperator));
    DataSchema finalSchema = new DataSchema(new String[]{"group", "avg"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator finalOperator =
        getOperator(finalSchema, List.of(avgCall), List.of(-1), List.of(0), AggType.FINAL, spillOptions);

    List<Object[]> resultRows = drainRows(finalOperator);
    resultRows.sort((left, right) -> Integer.compare((int) left[0], (int) right[0]));
    assertEquals(resultRows.size(), 2);
    assertEquals(resultRows.get(0), new Object[]{1, 2.0});
    assertEquals(resultRows.get(1), new Object[]{2, 15.0});
  }

  @Test
  public void testStrictSpillGroupLimitSurvivesDownstreamLimit()
      throws IOException {
    DataSchema schema = new DataSchema(new String[]{"group"}, new ColumnDataType[]{INT});
    BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(schema);
    for (int group = 0; group < 32; group++) {
      input.addRow(group);
    }
    _input = input.buildWithEos();
    Map<String, String> options = new HashMap<>(spillOptions(4));
    options.put(QueryOptionKey.NUM_GROUPS_LIMIT, "32");
    options.put(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true");
    AggregateOperator operator = getOperator(schema, List.of(), List.of(), List.of(0),
        PlanNode.NodeHint.EMPTY, options);
    LimitSortOperator limit = new LimitSortOperator(OperatorTestUtil.getTracingContext(), operator, schema, 0, 1, 1);

    assertTrue(limit.nextBlock().isData());
    MseBlock terminal = limit.nextBlock();
    assertTrue(terminal.isError());
    ErrorMseBlock error = (ErrorMseBlock) terminal;
    assertTrue(error.getErrorMessages().containsKey(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED));
    assertFalse(operator.hasBufferedState());
    assertEquals(spillDirectoryCount(), 0L);
  }

  @Test
  public void testExplicitGroupLimitCapsOutputWithoutTriggeringSpill() {
    DataSchema schema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    _input = new BlockListMultiStageOperator.Builder(schema)
        .addRow(1, 10.0).addRow(2, 20.0).addRow(3, 30.0).addRow(4, 40.0).finishBlock()
        .addRow(3, 1.0).addRow(4, 1.0).addRow(1, 1.0).addRow(2, 1.0).buildWithEos();
    Map<String, String> options = new HashMap<>(spillOptions(2));
    options.put(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES, "1048576");
    options.put(QueryOptionKey.NUM_GROUPS_LIMIT, "2");
    options.put(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "false");
    AggregateOperator operator = getOperator(schema, List.of(getSum(new RexExpression.InputRef(1))),
        List.of(-1), List.of(0), PlanNode.NodeHint.EMPTY, options);

    List<Object[]> rows = drainRows(operator);

    assertEquals(rows.size(), 2);
    assertNotEquals(rows.get(0)[0], rows.get(1)[0]);
    for (Object[] row : rows) {
      assertEquals(row[1], (int) row[0] * 10.0 + 1.0);
    }
    assertEquals(operator.copyStatMaps().getLong(AggregateOperator.StatKey.SPILL_COUNT), 0L);
    assertTrue(operator.copyStatMaps().getBoolean(AggregateOperator.StatKey.NUM_GROUPS_LIMIT_REACHED));
  }

  @Test
  public void testExplicitGroupLimitAfterMergingSerializedBatches() {
    DataSchema inputSchema = new DataSchema(new String[]{"group", "avg"}, new ColumnDataType[]{INT, OBJECT});
    DataSchema resultSchema = new DataSchema(new String[]{"group", "avg"}, new ColumnDataType[]{INT, DOUBLE});
    AggregationFunction<?, ?>[] functions =
        {new AvgAggregationFunction(List.of(ExpressionContext.forIdentifier("$1")), true)};
    List<Object[]> input = new ArrayList<>();
    for (int i = 0; i < 2048; i++) {
      input.add(new Object[]{i % 4, new AvgPair(i, 1)});
    }
    _input = new BlockListMultiStageOperator(OperatorTestUtil.getTracingContext(),
        new RowHeapDataBlock(input, inputSchema, functions).asSerialized());
    Map<String, String> options = new HashMap<>(spillOptions(2));
    options.put(QueryOptionKey.NUM_GROUPS_LIMIT, "2");
    options.put(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "false");
    RexExpression.FunctionCall avg =
        new RexExpression.FunctionCall(DOUBLE, SqlKind.AVG.name(), List.of(new RexExpression.InputRef(1)));
    AggregateOperator operator =
        getOperator(resultSchema, List.of(avg), List.of(-1), List.of(0), AggType.FINAL, options);

    List<Object[]> rows = drainRows(operator);

    assertEquals(rows.size(), 2);
    for (Object[] row : rows) {
      // Each key occurs at offsets 0, 4, ..., 2044 from its first occurrence.
      assertEquals(row[1], (int) row[0] + 1022.0);
    }
  }

  @Test
  public void testSpillRestoresMoreThanTheDefaultGroupLimit()
      throws IOException {
    DataSchema schema = new DataSchema(new String[]{"group"}, new ColumnDataType[]{INT});
    int groups = Server.DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_LIMIT + 1;
    BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(schema);
    for (int group = 0; group < groups; group++) {
      input.addRow(group);
    }
    _input = input.buildWithEos();
    Map<String, String> options = new HashMap<>(spillOptions(1));
    options.put(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES, "1048576");
    AggregateOperator operator =
        getOperator(schema, List.of(), List.of(), List.of(0), PlanNode.NodeHint.EMPTY, options);

    assertEquals(drainRows(operator).size(), groups);
    assertTrue(operator.copyStatMaps().getLong(AggregateOperator.StatKey.SPILL_COUNT) > 0);
    assertFalse(operator.copyStatMaps().getBoolean(AggregateOperator.StatKey.NUM_GROUPS_LIMIT_REACHED));
    assertEquals(spillDirectoryCount(), 0L);
  }

  @DataProvider(name = "spillCleanupActions")
  public Object[][] spillCleanupActions() {
    return new Object[][]{{"close"}, {"cancel"}, {"earlyTerminate"}};
  }

  @Test
  public void testEarlyTerminationBeforeInputDoesNotAggregate()
      throws IOException {
    AggregateOperator operator = createSpillingSumOperator(false);

    operator.earlyTerminate();

    assertFalse(operator.hasBufferedState());
    assertTrue(operator.nextBlock().isSuccess());
    assertEquals(spillDirectoryCount(), 0L);
  }

  @Test(dataProvider = "spillCleanupActions")
  public void testSpillCleanupOnTerminalAction(String action)
      throws IOException {
    AggregateOperator operator = createSpillingSumOperator(false);
    assertTrue(operator.nextBlock().isData());
    assertEquals(spillDirectoryCount(), 1L);

    switch (action) {
      case "close":
        operator.close();
        break;
      case "cancel":
        operator.cancel(new RuntimeException("cancelled"));
        break;
      case "earlyTerminate":
        operator.earlyTerminate();
        break;
      default:
        throw new IllegalArgumentException("Unsupported cleanup action: " + action);
    }

    assertEquals(spillDirectoryCount(), 0L);
    assertFalse(operator.hasBufferedState(), "Terminal actions should release aggregation buffers");
  }

  @Test
  public void testSpillCleanupOnUpstreamError()
      throws IOException {
    AggregateOperator operator = createSpillingSumOperator(true);

    MseBlock block = operator.nextBlock();

    assertTrue(block.isError());
    assertFalse(operator.hasBufferedState(), "Upstream errors should release aggregation buffers immediately");
    assertEquals(spillDirectoryCount(), 0L);
  }

  @DataProvider(name = "unsupportedSpillModes")
  public Object[][] unsupportedSpillModes() {
    return new Object[][]{
        {"global", 1}, {"trim", 1}, {"leaf-final", 2}, {"server-disabled", 2}, {"no-budget", 2}, {"broker", 2}
    };
  }

  @Test(dataProvider = "unsupportedSpillModes")
  public void testSpillDisabledForUnsupportedModes(String mode, int expectedRows)
      throws IOException {
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    _input = new BlockListMultiStageOperator.Builder(inputSchema).addRow(1, 1.0).addRow(2, 2.0).buildWithEos();
    boolean global = mode.equals("global");
    DataSchema resultSchema = global
        ? new DataSchema(new String[]{"sum"}, new ColumnDataType[]{DOUBLE})
        : new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    Map<String, String> options = new HashMap<>(spillOptions(2));
    options.put(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED, Boolean.toString(!mode.equals("server-disabled")));
    if (mode.equals("no-budget")) {
      options.remove(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES);
    }
    AggregateNode node = new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(),
        List.of(getSum(new RexExpression.InputRef(1))), List.of(-1), global ? List.of() : List.of(0), AggType.DIRECT,
        mode.equals("leaf-final"), null, mode.equals("trim") ? 1 : 0);
    int stageId = mode.equals("broker") ? 0 : 1;
    AggregateOperator operator = new AggregateOperator(OperatorTestUtil.getContext(options, stageId), _input, node);

    assertEquals(drainRows(operator).size(), expectedRows);
    assertEquals(operator.copyStatMaps().getLong(AggregateOperator.StatKey.SPILL_COUNT), 0);
    assertEquals(spillDirectoryCount(), 0L);
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testSpillRejectsZeroGroupLimitHint() {
    DataSchema schema = new DataSchema(new String[]{"group"}, new ColumnDataType[]{INT});
    PlanNode.NodeHint hint = new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        Map.of(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT, "0")));
    getOperator(schema, List.of(), List.of(), List.of(0), hint, spillOptions(2));
  }

  @Test
  public void testDisabledSpillStatsCanBeReadByLegacyNode()
      throws Exception {
    DataSchema inputSchema = new DataSchema(new String[]{"group"}, new ColumnDataType[]{INT});
    _input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1)
        .addRow(2)
        .buildWithEos();
    AggregateOperator operator =
        getOperator(inputSchema, List.of(), List.of(), List.of(0), PlanNode.NodeHint.EMPTY,
            Map.of(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED, "false"));
    drainRows(operator);
    StatMap<AggregateOperator.StatKey> statMap =
        OperatorTestUtil.getStatMap(AggregateOperator.StatKey.class, operator.calculateStats());
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    statMap.serialize(new DataOutputStream(bytes));

    StatMap<LegacyAggregateStatKey> legacyStatMap =
        StatMap.deserialize(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())),
            LegacyAggregateStatKey.class);

    assertEquals(legacyStatMap.getLong(LegacyAggregateStatKey.NUM_GROUPS), 2);
  }

  @Test
  public void testSpillRoundTripsAnyValueIntermediateResult() {
    RexExpression.FunctionCall anyValue =
        new RexExpression.FunctionCall(INT, SqlKind.ANY_VALUE.name(), List.of(new RexExpression.InputRef(1)));
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "anyValue"}, new ColumnDataType[]{INT, INT});
    _input = new BlockListMultiStageOperator.Builder(intermediateSchema)
        .addRow(1, 10)
        .finishBlock()
        .addRow(1, 20)
        .buildWithEos();
    AggregateOperator operator =
        getOperator(intermediateSchema, List.of(anyValue), List.of(-1), List.of(0), AggType.INTERMEDIATE,
            spillOptions(2));

    List<Object[]> rows = drainRows(operator);
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{1, 10});
  }

  @DataProvider(name = "binaryAnyValueModes")
  public Object[][] binaryAnyValueModes() {
    return new Object[][]{
        {BYTES, AggType.DIRECT},
        {BYTES, AggType.INTERMEDIATE},
        {UUID, AggType.DIRECT},
        {UUID, AggType.INTERMEDIATE}
    };
  }

  @Test(dataProvider = "binaryAnyValueModes")
  public void testSpillRoundTripsBinaryAnyValue(ColumnDataType dataType, AggType aggType) {
    RexExpression.FunctionCall anyValue =
        new RexExpression.FunctionCall(dataType, SqlKind.ANY_VALUE.name(), List.of(new RexExpression.InputRef(1)));
    DataSchema schema = new DataSchema(new String[]{"group", "anyValue"}, new ColumnDataType[]{INT, dataType});
    ByteArray firstValue = new ByteArray(new byte[16]);
    ByteArray secondValue = new ByteArray(new byte[]{
        1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1
    });
    _input = new BlockListMultiStageOperator.Builder(schema)
        .addRow(1, firstValue)
        .finishBlock()
        .addRow(1, secondValue)
        .buildWithEos();
    AggregateOperator operator =
        getOperator(schema, List.of(anyValue), List.of(-1), List.of(0), aggType, spillOptions(2));

    List<Object[]> rows = drainRows(operator);
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{1, firstValue});
  }

  @Test
  public void testAggregateWithFilter() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls =
        List.of(getSum(new RexExpression.InputRef(1)), getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1, 2);
    List<Integer> groupKeys = List.of(0);
    DataSchema inSchema =
        new DataSchema(new String[]{"group", "arg", "filterArg"}, new ColumnDataType[]{INT, DOUBLE, BOOLEAN});
    when(_input.nextBlock()).thenReturn(
            OperatorTestUtil.block(inSchema, new Object[]{2, 1.0, 0}, new Object[]{2, 2.0, 1}))
        .thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, 3.0, 1}))
        .thenReturn(SuccessMseBlock.INSTANCE);
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "sum", "sumWithFilter"}, new ColumnDataType[]{INT, DOUBLE, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 6.0, 5.0},
        "Expected three columns (group by key, agg value, agg value with filter), agg value is final result");
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFilteredAggregateWithNullValues() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls =
        List.of(getSum(new RexExpression.InputRef(1)), getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1, 2);
    List<Integer> groupKeys = List.of(0);
    DataSchema inSchema =
        new DataSchema(new String[]{"group", "arg", "filterArg"}, new ColumnDataType[]{INT, DOUBLE, BOOLEAN});
    // null for the filterArg should be treated as false
    when(_input.nextBlock()).thenReturn(
            OperatorTestUtil.block(inSchema, new Object[]{2, 1.0, null}, new Object[]{2, 2.0, 1}))
        .thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, 3.0, 1}))
        .thenReturn(SuccessMseBlock.INSTANCE);
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "sum", "sumWithFilter"}, new ColumnDataType[]{INT, DOUBLE, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 6.0, 5.0},
        "Expected three columns (group by key, agg value, agg value with filter), agg value is final result");
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testGroupByAggregateWithHashCollision() {
    _input = OperatorTestUtil.getOperator(OperatorTestUtil.OP_1);

    // Create an aggregation call with sum for first column and group by second column.
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(0)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(1);
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{STRING, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertEquals(resultRows.size(), 2);
    if (resultRows.get(0)[0].equals("Aa")) {
      assertEquals(resultRows.get(0), new Object[]{"Aa", 1.0});
      assertEquals(resultRows.get(1), new Object[]{"BB", 5.0});
    } else {
      assertEquals(resultRows.get(0), new Object[]{"BB", 5.0});
      assertEquals(resultRows.get(1), new Object[]{"Aa", 1.0});
    }
    assertTrue(operator.nextBlock().isSuccess());
  }

  @Test(expectedExceptions = IllegalStateException.class, expectedExceptionsMessageRegExp = ".*AVERAGE.*")
  public void shouldThrowOnUnknownAggFunction() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(INT, "AVERAGE", List.of()));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema resultSchema = new DataSchema(new String[]{"unknown"}, new ColumnDataType[]{DOUBLE});

    // When:
    getOperator(resultSchema, aggCalls, filterArgs, groupKeys);
  }

  @Test
  public void shouldReturnErrorBlockOnUnexpectedInputType() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema inSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    when(_input.nextBlock())
        // TODO: it is necessary to produce two values here, the operator only throws on second
        // (see the comment in Aggregate operator)
        .thenReturn(OperatorTestUtil.block(inSchema, new Object[]{2, "foo"}, new Object[]{2, "foo"}))
        .thenReturn(SuccessMseBlock.INSTANCE);
    DataSchema resultSchema = new DataSchema(new String[]{"sum"}, new ColumnDataType[]{DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isError(), "expected ERROR block from invalid computation");
    assertTrue(((ErrorMseBlock) block).getErrorMessages().get(QueryErrorCode.UNKNOWN)
            .contains("cannot be cast to class"),
        "expected it to fail with class cast exception");
  }

  @Test
  public void shouldHandleGroupLimitExceed() {
    // Given:
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        Map.of(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT, "1")));
    DataSchema inSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});

    _input = new BlockListMultiStageOperator.Builder(inSchema)
        .spied()
        .addRow(2, 1.0)
        .addRow(3, 2.0)
        .finishBlock()
        .addRow(3, 3.0)
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    Map<String, String> opChainMetadata = new HashMap<>();
    opChainMetadata.put(QueryOptionKey.NUM_GROUPS_WARNING_LIMIT, "1");
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys, nodeHint, opChainMetadata);

    // When:
    MseBlock block1 = operator.nextBlock();
    MseBlock block2 = operator.nextBlock();

    // Then:
    verify(_input).earlyTerminate();
    assertEquals(((MseBlock.Data) block1).getNumRows(), 1,
        "when group limit reach it should only return that many groups");
    assertTrue(block2.isEos(), "Second block is EOS (done processing)");

    MultiStageQueryStats stats = operator.calculateStats();
    StatMap<AggregateOperator.StatKey> statMap = OperatorTestUtil.getStatMap(AggregateOperator.StatKey.class, stats);
    assertTrue(statMap.getBoolean(AggregateOperator.StatKey.NUM_GROUPS_LIMIT_REACHED),
        "num groups limit should be reached");
    assertTrue(statMap.getBoolean(AggregateOperator.StatKey.NUM_GROUPS_WARNING_LIMIT_REACHED),
        "num groups warning limit should be reached");
    assertEquals(statMap.getLong(AggregateOperator.StatKey.NUM_GROUPS), 1,
        "Num groups should equal the limit since only one group was accepted");
  }

  @Test
  public void testDefaultGroupTrimSize() {
    OpChainExecutionContext context = OperatorTestUtil.getTracingContext();

    assertEquals(getAggregateOperator(context, null, 0, null).getGroupTrimSize(), Integer.MAX_VALUE);
    assertEquals(getAggregateOperator(context, null, 10, null).getGroupTrimSize(), 10);

    List<RelFieldCollation> collations = List.of(new RelFieldCollation(1));
    assertEquals(getAggregateOperator(context, null, 0, collations).getGroupTrimSize(), Integer.MAX_VALUE);
    assertEquals(getAggregateOperator(context, null, 10, collations).getGroupTrimSize(),
        Server.DEFAULT_MSE_MIN_GROUP_TRIM_SIZE);
  }

  @Test
  public void testGroupTrimSizeDependsOnContextValue() {
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "100"));
    assertEquals(getAggregateOperator(context, null, 5, List.of(new RelFieldCollation(1))).getGroupTrimSize(), 100);
  }

  @Test
  public void testGroupTrimHintOverridesContextValue() {
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        Map.of(PinotHintOptions.AggregateOptions.MSE_MIN_GROUP_TRIM_SIZE, "30")));
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "100"));
    assertEquals(getAggregateOperator(context, nodeHint, 5, List.of(new RelFieldCollation(1))).getGroupTrimSize(), 30);
  }

  @DataProvider
  public Object[][] orderedGroupTrimCases() {
    return new Object[][]{
        {"COUNT", null, false, 1},
        {"COUNT", null, true, 1},
        {"DISTINCTCOUNT", null, false, 1},
        {"DISTINCTCOUNT", null, true, 1},
        {"DISTINCTCOUNTHLL", null, false, 1},
        {"DISTINCTCOUNTHLL", null, true, 1},
        {"DISTINCTCOUNTSMARTHLL", null, false, 1},
        {"DISTINCTCOUNTSMARTHLL", null, true, 1},
        {"DISTINCTCOUNTSMARTHLL", "threshold=1", false, 1},
        {"DISTINCTCOUNTSMARTHLL", "threshold=1", true, 1},
        {"DISTINCTCOUNTHLL", null, false, 10}
    };
  }

  @Test(dataProvider = "orderedGroupTrimCases")
  public void testOrderedGroupTrimPreservesIntermediateResults(String functionName, @Nullable String parameters,
      boolean leafReturnFinalResult, int minGroupTrimSize) {
    OpChainExecutionContext context = OperatorTestUtil.getContext(
        Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, Integer.toString(minGroupTrimSize)));
    ColumnDataType finalType = functionName.equals("DISTINCTCOUNTHLL") || functionName.equals("COUNT")
        ? ColumnDataType.LONG
        : INT;
    List<RexExpression> operands = parameters == null
        ? List.of(new RexExpression.InputRef(1))
        : List.of(new RexExpression.InputRef(1), new RexExpression.Literal(STRING, parameters));
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(finalType, functionName, operands));
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.DESCENDING), new RelFieldCollation(0));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "distinctCount"}, new ColumnDataType[]{INT, finalType});
    ColumnDataType intermediateType = leafReturnFinalResult || functionName.equals("COUNT")
        ? finalType
        : ColumnDataType.OBJECT;
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "distinctCount"}, new ColumnDataType[]{INT, intermediateType});
    BlockListMultiStageOperator.Builder partials = new BlockListMultiStageOperator.Builder(context, intermediateSchema);
    // Each leaf has six groups with cardinalities 1..6. Disjoint partials must merge to cardinalities 2..12.
    for (int partition = 0; partition < 2; partition++) {
      BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(context, inputSchema);
      for (int group = 1; group <= 6; group++) {
        for (int value = 0; value < group; value++) {
          input.addRow(group, partition * 10 + value);
        }
      }
      AggregateOperator leaf = new AggregateOperator(context, input.buildWithEos(),
          new AggregateNode(-1, intermediateSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1),
              List.of(0), AggType.LEAF, leafReturnFinalResult, collations, 1));
      partials.addBlock(leaf.nextBlock());
      assertTrue(leaf.nextBlock().isSuccess());
    }
    AggregateOperator result = new AggregateOperator(context, partials.buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, leafReturnFinalResult, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), minGroupTrimSize == 1 ? 5 : 6);
    Map<Integer, Long> counts = new HashMap<>();
    for (Object[] row : rows) {
      counts.put((Integer) row[0], ((Number) row[1]).longValue());
    }
    assertEquals(counts, minGroupTrimSize == 1
        ? Map.of(2, 4L, 3, 6L, 4, 8L, 5, 10L, 6, 12L)
        : Map.of(1, 2L, 2, 4L, 3, 6L, 4, 8L, 5, 10L, 6, 12L));
    assertTrue(result.nextBlock().isSuccess());
  }

  /// Each leaf returns the final results over its own partition of values, and the final stage merges them.
  @Test
  public void testLeafReturnFinalResultWithoutGroupBy() {
    OpChainExecutionContext context = OperatorTestUtil.getContext(Map.of());
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(INT, "DISTINCTCOUNT", List.of(new RexExpression.InputRef(0))),
            new RexExpression.FunctionCall(DOUBLE, "SUM", List.of(new RexExpression.InputRef(1))));
    DataSchema inputSchema = new DataSchema(new String[]{"value", "num"}, new ColumnDataType[]{INT, INT});
    DataSchema resultSchema = new DataSchema(new String[]{"distinctCount", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    BlockListMultiStageOperator.Builder partials = new BlockListMultiStageOperator.Builder(context, resultSchema);
    // Each leaf has 5 values of its own, each appearing twice.
    for (int partition = 0; partition < 2; partition++) {
      BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(context, inputSchema);
      for (int value = 0; value < 5; value++) {
        input.addRow(partition * 10 + value, 1);
        input.addRow(partition * 10 + value, 1);
      }
      AggregateOperator leaf = new AggregateOperator(context, input.buildWithEos(),
          new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1, -1), List.of(),
              AggType.LEAF, true, null, 0));
      MseBlock leafBlock = leaf.nextBlock();
      List<Object[]> leafRows = ((MseBlock.Data) leafBlock).asRowHeap().getRows();
      assertEquals(leafRows.size(), 1);
      assertEquals(leafRows.get(0), new Object[]{5, 10.0});
      partials.addBlock(leafBlock);
      assertTrue(leaf.nextBlock().isSuccess());
    }
    AggregateOperator result = new AggregateOperator(context, partials.buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1, -1), List.of(),
            AggType.FINAL, true, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{10, 20.0});
    assertTrue(result.nextBlock().isSuccess());
  }

  /// Without any input row, the final stage returns the results of the empty input.
  @Test
  public void testLeafReturnFinalResultWithoutGroupByEmptyInput() {
    OpChainExecutionContext context = OperatorTestUtil.getContext(Map.of());
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(INT, "DISTINCTCOUNT", List.of(new RexExpression.InputRef(0))),
            new RexExpression.FunctionCall(DOUBLE, "SUM", List.of(new RexExpression.InputRef(1))));
    DataSchema resultSchema = new DataSchema(new String[]{"distinctCount", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator result = new AggregateOperator(context,
        new BlockListMultiStageOperator.Builder(context, resultSchema).buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1, -1), List.of(),
            AggType.FINAL, true, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{0, null});
    assertTrue(result.nextBlock().isSuccess());
  }

  /// When `leafReturnFinalResult` is true and a leaf sends `null` for a group (e.g., an older server running
  /// `SumAggregationFunction` for `SUM0`), `FINAL` must still resolve `null` through `extractFinalResult` so
  /// `SUM0` returns `0.0` instead of `null`.
  @Test
  public void testLeafReturnFinalResultGroupByResolvesNullSum0() {
    OpChainExecutionContext context = OperatorTestUtil.getContext(Map.of());
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(DOUBLE, "SUM0", List.of(new RexExpression.InputRef(1))));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum0"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator result = new AggregateOperator(context,
        new BlockListMultiStageOperator.Builder(context, resultSchema).addRow(1, null).buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, true, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{1, 0.0});
    assertTrue(result.nextBlock().isSuccess());
  }

  @DataProvider
  public Object[][] groupByCases() {
    return new Object[][]{{false}, {true}};
  }

  /// The leaves return array final results as arrays, in a row heap block as well as in a serialized one, and the
  /// final stage merges them.
  @Test(dataProvider = "groupByCases")
  public void testLeafReturnFinalResultWithArrayResult(boolean groupBy) {
    OpChainExecutionContext context = OperatorTestUtil.getContext(Map.of());
    // The leaf input is ([group,] timestamp, step) and the leaf output is ([group,] funnel), so the first argument of
    // the function call refers to the timestamp in the leaf and to the leaf result in the final stage.
    int numKeys = groupBy ? 1 : 0;
    DataSchema inputSchema = groupBy
        ? new DataSchema(new String[]{"group", "timestamp", "step"},
            new ColumnDataType[]{INT, ColumnDataType.LONG, BOOLEAN})
        : new DataSchema(new String[]{"timestamp", "step"}, new ColumnDataType[]{ColumnDataType.LONG, BOOLEAN});
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(ColumnDataType.INT_ARRAY,
        "FUNNELMATCHSTEP", List.of(new RexExpression.InputRef(numKeys),
            new RexExpression.Literal(ColumnDataType.LONG, 1000L), new RexExpression.Literal(INT, 1),
            new RexExpression.InputRef(numKeys + 1))));
    List<Integer> groupKeys = groupBy ? List.of(0) : List.of();
    DataSchema resultSchema = groupBy
        ? new DataSchema(new String[]{"group", "funnel"}, new ColumnDataType[]{INT, ColumnDataType.INT_ARRAY})
        : new DataSchema(new String[]{"funnel"}, new ColumnDataType[]{ColumnDataType.INT_ARRAY});
    BlockListMultiStageOperator.Builder leafResults = new BlockListMultiStageOperator.Builder(context, resultSchema);
    // Only the event of the first leaf matches the step. The first leaf block stays a row heap, and the second one is
    // serialized.
    for (int step = 1; step >= 0; step--) {
      Object[] row = groupBy ? new Object[]{1, 1L, step} : new Object[]{1L, step};
      AggregateOperator leaf = new AggregateOperator(context,
          new BlockListMultiStageOperator(context, OperatorTestUtil.block(inputSchema, row)),
          new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), groupKeys,
              AggType.LEAF, true, null, 0));
      MseBlock.Data leafBlock = (MseBlock.Data) leaf.nextBlock();
      leafResults.addBlock(step == 1 ? leafBlock : leafBlock.asSerialized());
      assertTrue(leaf.nextBlock().isSuccess());
    }
    AggregateOperator result = new AggregateOperator(context, leafResults.buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), groupKeys,
            AggType.FINAL, true, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), groupBy ? new Object[]{1, new int[]{1}} : new Object[]{new int[]{1}});
    assertTrue(result.nextBlock().isSuccess());
  }

  @DataProvider
  public Object[][] approximatedResultCases() {
    return new Object[][]{{true, 1, true}, {true, 10, false}, {false, 1, true}, {false, 10, false}};
  }

  /// A SMART function that switches to a sketch is reported in the operator stats, which the broker reads.
  @Test(dataProvider = "approximatedResultCases")
  public void testApproximatedResultStat(boolean groupBy, int threshold, boolean expected) {
    OpChainExecutionContext context = OperatorTestUtil.getContext(Map.of());
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(INT, "DISTINCTCOUNTSMARTHLL",
        List.of(new RexExpression.InputRef(1), new RexExpression.Literal(STRING, "threshold=" + threshold))));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(context, inputSchema);
    for (int value = 0; value < 3; value++) {
      input.addRow(1, value);
    }
    List<Integer> groupKeys = groupBy ? List.of(0) : List.of();
    DataSchema resultSchema = groupBy
        ? new DataSchema(new String[]{"group", "distinctCount"}, new ColumnDataType[]{INT, INT})
        : new DataSchema(new String[]{"distinctCount"}, new ColumnDataType[]{INT});
    AggregateOperator operator = new AggregateOperator(context, input.buildWithEos(),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), groupKeys,
            AggType.DIRECT, false, null, 0));

    assertEquals(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows().size(), 1);
    assertTrue(operator.nextBlock().isSuccess());
    StatMap<AggregateOperator.StatKey> statMap =
        OperatorTestUtil.getStatMap(AggregateOperator.StatKey.class, operator.calculateStats());
    assertEquals(statMap.getBoolean(AggregateOperator.StatKey.APPROXIMATED_RESULT), expected);

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.AGGREGATE.mergeInto(brokerResponse, statMap);
    assertEquals(brokerResponse.isApproximatedResult(), expected);
  }

  @Test
  public void testOrderedSumPrecisionGroupTrimUsesNumericResults() {
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "1"));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(ColumnDataType.BIG_DECIMAL,
        "SUMPRECISION", List.of(new RexExpression.InputRef(1))));
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, ColumnDataType.OBJECT});
    AggregateOperator leaf = new AggregateOperator(context,
        new BlockListMultiStageOperator(context, OperatorTestUtil.block(inputSchema, new Object[]{1, 5},
            new Object[]{2, 6}, new Object[]{3, 7}, new Object[]{4, 8}, new Object[]{5, 9}, new Object[]{6, 100})),
        new AggregateNode(-1, intermediateSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.LEAF, false, List.of(new RelFieldCollation(1, RelFieldCollation.Direction.DESCENDING)), 1));
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, ColumnDataType.BIG_DECIMAL});
    AggregateOperator result = new AggregateOperator(context, leaf,
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, false, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.size(), 5);
    assertEquals(rows.stream().map(row -> row[0]).sorted().toList(), List.of(2, 3, 4, 5, 6));
    assertEquals(rows.stream().filter(row -> row[0].equals(6)).findFirst().orElseThrow()[1], BigDecimal.valueOf(100));
    assertTrue(result.nextBlock().isSuccess());
  }

  @Test
  public void testOrderedGroupTrimPreservesFunnelEvents() {
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "1"));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "timestamp", "step"},
        new ColumnDataType[]{INT, ColumnDataType.LONG, BOOLEAN});
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(INT, "FUNNELMAXSTEP",
        List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.LONG, 1000L),
            new RexExpression.Literal(INT, 1), new RexExpression.InputRef(2))));
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "funnel"}, new ColumnDataType[]{INT, ColumnDataType.OBJECT});
    AggregateOperator leaf = new AggregateOperator(context,
        new BlockListMultiStageOperator(context,
            OperatorTestUtil.block(inputSchema, new Object[]{1, 1L, 1}, new Object[]{2, 2L, 1}, new Object[]{3, 3L, 1},
                new Object[]{4, 4L, 1}, new Object[]{5, 5L, 1}, new Object[]{6, 6L, 1})),
        new AggregateNode(-1, intermediateSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.LEAF, false, List.of(new RelFieldCollation(1), new RelFieldCollation(0)), 1));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "funnel"}, new ColumnDataType[]{INT, INT});
    AggregateOperator result = new AggregateOperator(context, leaf,
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, false, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.stream().map(row -> row[0]).sorted().toList(), List.of(1, 2, 3, 4, 5));
    rows.forEach(row -> assertEquals(row[1], 1));
    assertTrue(result.nextBlock().isSuccess());
  }

  @Test
  public void testOrderedRawHllGroupTrimUsesNativeCardinalities() {
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "1"));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    BlockListMultiStageOperator.Builder inputBuilder = new BlockListMultiStageOperator.Builder(context, inputSchema);
    for (int group = 1; group <= 6; group++) {
      for (int value = 0; value < group; value++) {
        inputBuilder.addRow(group, group * 10 + value);
      }
    }
    MseBlock.Data input = (MseBlock.Data) inputBuilder.buildWithEos().nextBlock();
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(STRING, "DISTINCTCOUNTRAWHLL",
        List.of(new RexExpression.InputRef(1), new RexExpression.Literal(INT, 12))));
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.DESCENDING), new RelFieldCollation(0));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "hll"}, new ColumnDataType[]{INT, STRING});
    AggregateOperator direct = new AggregateOperator(context, new BlockListMultiStageOperator(context, input),
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.DIRECT, false, null, 0));
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "hll"}, new ColumnDataType[]{INT, ColumnDataType.OBJECT});
    AggregateOperator leaf = new AggregateOperator(context, new BlockListMultiStageOperator(context, input),
        new AggregateNode(-1, intermediateSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.LEAF, false, collations, 1));
    AggregateOperator result = new AggregateOperator(context, leaf,
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, false, null, 0));

    List<Object[]> expected = ((MseBlock.Data) direct.nextBlock()).asRowHeap().getRows().stream()
        .filter(row -> !row[0].equals(1)).toList();
    List<Object[]> actual = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(actual.stream().map(row -> row[0]).sorted().toList(), List.of(2, 3, 4, 5, 6));
    assertEqualsNoOrder(actual.stream().map(row -> List.of(row)).toArray(),
        expected.stream().map(row -> List.of(row)).toArray());
    assertTrue(result.nextBlock().isSuccess());
  }

  @Test
  public void testOrderedHistogramGroupTrimComparesArrays() {
    OpChainExecutionContext context =
        OperatorTestUtil.getContext(Map.of(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, "1"));
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    List<RexExpression.FunctionCall> aggCalls = List.of(new RexExpression.FunctionCall(ColumnDataType.DOUBLE_ARRAY,
        "HISTOGRAM", List.of(new RexExpression.InputRef(1), new RexExpression.Literal(DOUBLE, 0.0),
            new RexExpression.Literal(DOUBLE, 10.0), new RexExpression.Literal(INT, 10))));
    DataSchema intermediateSchema =
        new DataSchema(new String[]{"group", "histogram"}, new ColumnDataType[]{INT, ColumnDataType.OBJECT});
    BlockListMultiStageOperator.Builder input = new BlockListMultiStageOperator.Builder(context, inputSchema);
    for (int group = 1; group <= 6; group++) {
      for (int value = 0; value < group; value++) {
        input.addRow(group, 1);
      }
    }
    AggregateOperator leaf = new AggregateOperator(context, input.buildWithEos(),
        new AggregateNode(-1, intermediateSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.LEAF, false, List.of(new RelFieldCollation(1, RelFieldCollation.Direction.DESCENDING)), 1));
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "histogram"}, new ColumnDataType[]{INT, ColumnDataType.DOUBLE_ARRAY});
    AggregateOperator result = new AggregateOperator(context, leaf,
        new AggregateNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), aggCalls, List.of(-1), List.of(0),
            AggType.FINAL, false, null, 0));

    List<Object[]> rows = ((MseBlock.Data) result.nextBlock()).asRowHeap().getRows();
    assertEquals(rows.stream().map(row -> row[0]).sorted().toList(), List.of(2, 3, 4, 5, 6));
    rows.forEach(row -> assertEquals(((double[]) row[1])[1], ((Integer) row[0]).doubleValue()));
    assertTrue(result.nextBlock().isSuccess());
  }

  private AggregateOperator getAggregateOperator(OpChainExecutionContext context, PlanNode.NodeHint nodeHint, int limit,
      @Nullable List<RelFieldCollation> collations) {
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    return new AggregateOperator(context, _input,
        new AggregateNode(-1, resultSchema, nodeHint, List.of(), aggCalls, filterArgs, groupKeys, AggType.DIRECT, false,
            collations, limit));
  }

  @Test
  public void shouldRecordNumGroupsBelowLimit() {
    // Given: 1 distinct group key, limit = 2 — below limit, no overflow
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> filterArgs = List.of(-1);
    List<Integer> groupKeys = List.of(0);
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        Map.of(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT, "2")));
    DataSchema inSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});

    _input = new BlockListMultiStageOperator.Builder(inSchema)
        .addRow(2, 1.0)
        .addRow(2, 2.0)
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    AggregateOperator operator = getOperator(resultSchema, aggCalls, filterArgs, groupKeys, nodeHint, Map.of());

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertTrue(operator.nextBlock().isEos());
    MultiStageQueryStats stats = operator.calculateStats();
    StatMap<AggregateOperator.StatKey> statMap = OperatorTestUtil.getStatMap(AggregateOperator.StatKey.class, stats);
    assertFalse(statMap.getBoolean(AggregateOperator.StatKey.NUM_GROUPS_LIMIT_REACHED),
        "Num groups limit should not be reached when groups are below limit");
    assertEquals(statMap.getLong(AggregateOperator.StatKey.NUM_GROUPS), 1,
        "Num groups should equal 1");
  }

  private static RexExpression.FunctionCall getSum(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.SUM.name(), List.of(arg));
  }

  private static List<MseBlock.Data> drainDataBlocks(AggregateOperator operator) {
    List<MseBlock.Data> blocks = new ArrayList<>();
    MseBlock block = operator.nextBlock();
    while (block.isData()) {
      blocks.add((MseBlock.Data) block);
      block = operator.nextBlock();
    }
    assertTrue(block.isSuccess());
    return blocks;
  }

  private static List<Object[]> drainRows(AggregateOperator operator) {
    List<Object[]> rows = new ArrayList<>();
    for (MseBlock.Data block : drainDataBlocks(operator)) {
      rows.addAll(block.asRowHeap().getRows());
    }
    return rows;
  }

  private AggregateOperator createSpillingSumOperator(boolean error) {
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, DOUBLE});
    BlockListMultiStageOperator.Builder inputBuilder = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 1.0)
        .finishBlock()
        .addRow(2, 2.0);
    _input = error
        ? inputBuilder.buildWithError(ErrorMseBlock.fromException(new RuntimeException("upstream failure")))
        : inputBuilder.buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "sum"}, new ColumnDataType[]{INT, DOUBLE});
    return getOperator(resultSchema, List.of(getSum(new RexExpression.InputRef(1))), List.of(-1), List.of(0),
        PlanNode.NodeHint.EMPTY, spillOptions(2));
  }

  private long spillDirectoryCount()
      throws IOException {
    try (var entries = Files.list(_spillRoot)) {
      return entries.count();
    }
  }

  private Map<String, String> spillOptions(int partitions) {
    return Map.of(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED, "true",
        QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES, "1",
        QueryOptionKey.MSE_AGGREGATION_SPILL_PARTITIONS, Integer.toString(partitions),
        QueryOptionKey.MSE_AGGREGATION_SPILL_DIR, _spillRoot.toString(),
        QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_DISK_BYTES, "1073741824");
  }

  private AggregateOperator getOperator(DataSchema resultSchema, List<RexExpression.FunctionCall> aggCalls,
      List<Integer> filterArgs, List<Integer> groupKeys, PlanNode.NodeHint nodeHint,
      Map<String, String> opChainMetadata) {
    return getOperator(resultSchema, aggCalls, filterArgs, groupKeys, AggType.DIRECT, nodeHint, opChainMetadata);
  }

  private AggregateOperator getOperator(DataSchema resultSchema, List<RexExpression.FunctionCall> aggCalls,
      List<Integer> filterArgs, List<Integer> groupKeys, AggType aggType, Map<String, String> opChainMetadata) {
    return getOperator(resultSchema, aggCalls, filterArgs, groupKeys, aggType, PlanNode.NodeHint.EMPTY,
        opChainMetadata);
  }

  private AggregateOperator getOperator(DataSchema resultSchema, List<RexExpression.FunctionCall> aggCalls,
      List<Integer> filterArgs, List<Integer> groupKeys, AggType aggType, PlanNode.NodeHint nodeHint,
      Map<String, String> opChainMetadata) {
    int stageId = opChainMetadata.containsKey(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_MEMORY_BYTES) ? 1 : 0;
    return new AggregateOperator(OperatorTestUtil.getContext(opChainMetadata, stageId), _input,
        new AggregateNode(-1, resultSchema, nodeHint, List.of(), aggCalls, filterArgs, groupKeys, aggType, false, null,
            0));
  }

  private AggregateOperator getOperator(DataSchema resultSchema, List<RexExpression.FunctionCall> aggCalls,
      List<Integer> filterArgs, List<Integer> groupKeys) {
    return getOperator(resultSchema, aggCalls, filterArgs, groupKeys, PlanNode.NodeHint.EMPTY, Map.of());
  }

  private enum LegacyAggregateStatKey implements StatMap.Key {
    EXECUTION_TIME_MS(StatMap.Type.LONG),
    EMITTED_ROWS(StatMap.Type.LONG),
    GROUPS_TRIMMED(StatMap.Type.BOOLEAN),
    NUM_GROUPS_LIMIT_REACHED(StatMap.Type.BOOLEAN),
    NUM_GROUPS_WARNING_LIMIT_REACHED(StatMap.Type.BOOLEAN),
    NUM_GROUPS(StatMap.Type.LONG) {
      @Override
      public long merge(long value1, long value2) {
        return Math.max(value1, value2);
      }
    },
    ALLOCATED_MEMORY_BYTES(StatMap.Type.LONG),
    GC_TIME_MS(StatMap.Type.LONG);

    private final StatMap.Type _type;

    LegacyAggregateStatKey(StatMap.Type type) {
      _type = type;
    }

    @Override
    public StatMap.Type getType() {
      return _type;
    }
  }
}
