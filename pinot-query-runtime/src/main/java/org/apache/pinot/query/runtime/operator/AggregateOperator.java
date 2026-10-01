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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.common.datablock.DataBlock;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.operator.docvalsets.DataBlockValSet;
import org.apache.pinot.core.operator.docvalsets.FilteredDataBlockValSet;
import org.apache.pinot.core.operator.docvalsets.FilteredRowBasedBlockValSet;
import org.apache.pinot.core.operator.docvalsets.RowBasedBlockValSet;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionFactory;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.aggregation.function.CountAggregationFunction;
import org.apache.pinot.core.util.DataBlockExtractUtils;
import org.apache.pinot.core.util.GroupByUtils;
import org.apache.pinot.query.parser.CalciteRexExpressionParser;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// AggregateOperator is used to aggregate values over a (potentially empty) set of group by keys in V2/MSQE.
/// Output data will be in the format of \[group by key, aggregate result1, ... aggregate resultN\]
/// When the list of aggregation calls is empty, this class is used to calculate distinct result based on group by keys.
public class AggregateOperator extends MultiStageOperator {
  private static final Logger LOGGER = LoggerFactory.getLogger(AggregateOperator.class);
  private static final String EXPLAIN_NAME = "AGGREGATE_OPERATOR";
  private static final int SPILL_CHECK_ROWS = 1024;
  private static final CountAggregationFunction COUNT_STAR_AGG_FUNCTION =
      new CountAggregationFunction(List.of(ExpressionContext.forIdentifier("*")), false);

  private final MultiStageOperator _input;
  private final DataSchema _resultSchema;
  private final AggregationFunction<?, ?>[] _aggFunctions;
  /// Whether this operator groups. Decides which of the two executors below is in use; kept separate from them so
  /// that releasing an executor cannot change the mode.
  private final boolean _isGroupBy;
  @Nullable
  private final SpillState _spill;
  @Nullable
  private MultistageAggregationExecutor _aggregationExecutor;
  @Nullable
  private MultistageGroupByExecutor _groupByExecutor;

  @Nullable
  private MseBlock.Eos _eosBlock;
  private final StatMap<StatKey> _statMap = new StatMap<>(StatKey.class);

  private final int _numGroupsLimit;
  private final boolean _errorOnNumGroupsLimit;

  // trimming - related members
  private final int _groupTrimSize;
  @Nullable
  private final List<RelFieldCollation> _collations;

  public AggregateOperator(OpChainExecutionContext context, MultiStageOperator input, AggregateNode node) {
    this(context, input, node, ArrayUtils.EMPTY_INT_ARRAY);
  }

  @VisibleForTesting
  @Nullable
  MultistageGroupByExecutor getGroupByExecutor() {
    return _groupByExecutor;
  }

  /// @param mvKeyIndexes the positions of the multi-value keys in the group keys, empty for a plain aggregate. See
  ///                     [MvAggregateOperator].
  protected AggregateOperator(OpChainExecutionContext context, MultiStageOperator input, AggregateNode node,
      int[] mvKeyIndexes) {
    super(context);
    _resultSchema = node.getDataSchema();
    _aggFunctions = getAggFunctions(node.getAggCalls());
    int numFunctions = _aggFunctions.length;

    // Process the filter argument indices
    List<Integer> filterArgs = node.getFilterArgs();
    int[] filterArgIds = new int[numFunctions];
    int maxFilterArgId = -1;
    for (int i = 0; i < numFunctions; i++) {
      filterArgIds[i] = filterArgs.get(i);
      maxFilterArgId = Math.max(maxFilterArgId, filterArgIds[i]);
    }

    /// Grouping-set aggregates never reach this operator directly: PlanNodeToOpChain pre-wraps the input in a
    /// RepeatOperator and rewrites the node into the equivalent plain GROUP BY over the expanded input.
    List<Integer> groupKeys = node.getGroupKeys();
    _input = input;

    int groupTrimSize = Integer.MAX_VALUE;
    List<RelFieldCollation> trimCollations = null;
    int limit = node.getLimit();
    int minGroupTrimSize = getMinGroupTrimSize(node.getNodeHint(), context.getOpChainMetadata());
    if (limit > 0 && minGroupTrimSize > 0) {
      // Trim is enabled
      List<RelFieldCollation> collations = node.getCollations();
      if (collations.isEmpty()) {
        // TODO: Keeping only 'LIMIT' groups can cause inaccurate result because the groups are randomly selected
        //       without ordering. Consider ordering on group-by columns if no ordering is specified.
        groupTrimSize = limit;
      } else {
        groupTrimSize = GroupByUtils.getTableCapacity(limit, minGroupTrimSize);
        if (groupTrimSize < Integer.MAX_VALUE) {
          trimCollations = collations;
        }
      }
    }
    _groupTrimSize = groupTrimSize;
    _collations = trimCollations;

    Map<String, String> metadata = context.getOpChainMetadata();
    PlanNode.NodeHint hint = node.getNodeHint();
    _errorOnNumGroupsLimit = getErrorOnNumGroupsLimit(hint, metadata);
    _isGroupBy = !groupKeys.isEmpty();
    if (!_isGroupBy) {
      _spill = null;
      _numGroupsLimit = Integer.MAX_VALUE;
      _aggregationExecutor = new MultistageAggregationExecutor(_aggFunctions, filterArgIds, maxFilterArgId,
          node.getAggType(), node.isLeafReturnFinalResult(), _resultSchema);
      return;
    }

    int[] groupKeyIds = getGroupKeyIds(groupKeys);
    // Stage 0 can run inlined aggregates on the broker, where metadata comes directly from the request.
    boolean spillEligible = context.getStageId() != 0 && mvKeyIndexes.length == 0 && !node.isLeafReturnFinalResult()
        && groupTrimSize == Integer.MAX_VALUE && QueryOptionsUtils.isMSEAggregationSpillEnabled(metadata);
    Long budget = spillEligible ? QueryOptionsUtils.getMSEAggregationSpillMaxMemoryBytes(metadata) : null;
    if (budget == null) {
      _spill = null;
      _groupByExecutor = new MultistageGroupByExecutor(groupKeyIds, mvKeyIndexes, _aggFunctions, filterArgIds,
          maxFilterArgId, node.getAggType(), node.isLeafReturnFinalResult(), _resultSchema, metadata, hint);
      _numGroupsLimit = _groupByExecutor.getNumGroupsLimit();
    } else {
      _spill = new SpillState(groupKeyIds, filterArgIds, maxFilterArgId, node.getAggType(), hint, budget);
      _groupByExecutor = _spill.newInputExecutor();
      _numGroupsLimit = MultistageGroupByExecutor.getNumGroupsLimit(metadata, hint, Integer.MAX_VALUE);
    }
  }

  private static int getMinGroupTrimSize(PlanNode.NodeHint nodeHint, Map<String, String> opChainMetadata) {
    String option = getOption(nodeHint, PinotHintOptions.AggregateOptions.MSE_MIN_GROUP_TRIM_SIZE);
    if (option != null) {
      return Integer.parseInt(option);
    }
    Integer minGroupTrimSize = QueryOptionsUtils.getMSEMinGroupTrimSize(opChainMetadata);
    return minGroupTrimSize != null ? minGroupTrimSize : Server.DEFAULT_MSE_MIN_GROUP_TRIM_SIZE;
  }

  private static boolean getErrorOnNumGroupsLimit(PlanNode.NodeHint nodeHint, Map<String, String> opChainMetadata) {
    String option = getOption(nodeHint, PinotHintOptions.AggregateOptions.ERROR_ON_NUM_GROUPS_LIMIT);
    return option != null ? Boolean.parseBoolean(option) : QueryOptionsUtils.getErrorOnNumGroupsLimit(opChainMetadata);
  }

  @Nullable
  private static String getOption(PlanNode.NodeHint nodeHint, String key) {
    Map<String, String> options = nodeHint.getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
    return options != null ? options.get(key) : null;
  }

  @Override
  public void registerExecution(long time, int numRows, long memoryUsedBytes, long gcTimeMs) {
    _statMap.merge(StatKey.EXECUTION_TIME_MS, time);
    _statMap.merge(StatKey.EMITTED_ROWS, numRows);
    _statMap.merge(StatKey.ALLOCATED_MEMORY_BYTES, memoryUsedBytes);
    _statMap.merge(StatKey.GC_TIME_MS, gcTimeMs);
  }

  @Override
  public Type getOperatorType() {
    return Type.AGGREGATE;
  }

  @Override
  protected Logger logger() {
    return LOGGER;
  }

  @Override
  public List<MultiStageOperator> getChildOperators() {
    return List.of(_input);
  }

  @Override
  public String toExplainString() {
    return EXPLAIN_NAME;
  }

  @Override
  protected MseBlock getNextBlock()
      throws Exception {
    try {
      return getNextBlockInternal();
    } catch (Exception e) {
      releaseBuffers();
      throw e;
    }
  }

  private MseBlock getNextBlockInternal() {
    if (_eosBlock != null) {
      return hasSpilled() ? _spill.nextBlock() : _eosBlock;
    }
    if (_spill != null) {
      _eosBlock = _spill.consumeInput();
    } else {
      _eosBlock = _isGroupBy ? consumeGroupBy() : consumeAggregation();
    }
    if (_eosBlock.isError()) {
      releaseBuffers();
      return _eosBlock;
    }
    if (hasSpilled()) {
      _spill.spillCurrentGroups();
      _groupByExecutor = null;
      return _spill.nextBlock();
    }
    MseBlock block = produceAggregatedBlock();
    releaseBuffers();
    return block;
  }

  /// Releases aggregation buffers and spill files on every terminal path without changing already-emitted rows.
  @Override
  protected void releaseBuffers() {
    _aggregationExecutor = null;
    _groupByExecutor = null;
    if (_eosBlock == null) {
      _eosBlock = SuccessMseBlock.INSTANCE;
    }
    if (_spill != null) {
      _spill.close();
    }
  }

  @Override
  protected boolean hasBufferedState() {
    return _aggregationExecutor != null || _groupByExecutor != null || hasSpilled();
  }

  private boolean hasSpilled() {
    return _spill != null && _spill._manager != null;
  }

  private MseBlock produceAggregatedBlock() {
    if (!_isGroupBy) {
      assert _aggregationExecutor != null;
      List<Object[]> rows = _aggregationExecutor.getResult();
      recordApproximatedResult();
      return new RowHeapDataBlock(rows, _resultSchema, _aggFunctions);
    } else {
      assert _groupByExecutor != null;
      List<Object[]> rows;
      if (_collations != null) {
        rows = _groupByExecutor.getResult(_collations, _groupTrimSize);
      } else {
        rows = _groupByExecutor.getResult(Math.min(_groupTrimSize, _numGroupsLimit));
      }
      recordApproximatedResult();

      recordGroupCount(_groupByExecutor, Math.min(_groupByExecutor.getNumGroups(), _numGroupsLimit));
      if (_groupByExecutor.getRowsProcessed() > _groupTrimSize) {
        _statMap.merge(StatKey.GROUPS_TRIMMED, true);
      }
      return rows.isEmpty() ? _eosBlock : new RowHeapDataBlock(rows, _resultSchema, _aggFunctions);
    }
  }

  private void recordGroupCount(MultistageGroupByExecutor executor, int numGroups) {
    _statMap.merge(StatKey.NUM_GROUPS, numGroups);
    if (numGroups >= _numGroupsLimit) {
      if (_errorOnNumGroupsLimit) {
        throw QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED.asException(
            "NUM_GROUPS_LIMIT has been reached at: " + _operatorId);
      }
      _statMap.merge(StatKey.NUM_GROUPS_LIMIT_REACHED, true);
      _input.earlyTerminate();
    }
    if (numGroups >= executor.getNumGroupsWarningLimit()
        && !_statMap.getBoolean(StatKey.NUM_GROUPS_WARNING_LIMIT_REACHED)) {
      LOGGER.warn("numGroups reached warning limit: {} (actual: {})", executor.getNumGroupsWarningLimit(), numGroups);
      _statMap.merge(StatKey.NUM_GROUPS_WARNING_LIMIT_REACHED, true);
    }
  }

  /// Records a function that returned an approximate final result while the executor extracted the results, see
  /// [AggregationFunction#hasApproximatedResult()].
  private void recordApproximatedResult() {
    if (AggregationFunctionUtils.hasApproximatedResult(_aggFunctions)) {
      _statMap.merge(StatKey.APPROXIMATED_RESULT, true);
    }
  }

  @Override
  public StatMap<StatKey> copyStatMaps() {
    return new StatMap<>(_statMap);
  }

  /// Consumes the input blocks as a group by
  ///
  /// @return the last block, which must always be either an error or the end of the stream
  private MseBlock.Eos consumeGroupBy() {
    assert _groupByExecutor != null;
    MseBlock block = _input.nextBlock();
    while (block.isData()) {
      _groupByExecutor.processBlock((MseBlock.Data) block);
      checkTerminationAndSampleUsage();
      block = _input.nextBlock();
    }
    return (MseBlock.Eos) block;
  }

  /// Consumes the input blocks as an aggregation
  ///
  /// @return the last block, which must always be either an error or the end of the stream
  private MseBlock.Eos consumeAggregation() {
    assert _aggregationExecutor != null;
    MseBlock block = _input.nextBlock();
    while (block.isData()) {
      _aggregationExecutor.processBlock((MseBlock.Data) block);
      checkTerminationAndSampleUsage();
      block = _input.nextBlock();
    }
    return (MseBlock.Eos) block;
  }

  private AggregationFunction<?, ?>[] getAggFunctions(List<RexExpression.FunctionCall> aggCalls) {
    int numFunctions = aggCalls.size();
    AggregationFunction<?, ?>[] aggFunctions = new AggregationFunction[numFunctions];
    for (int i = 0; i < numFunctions; i++) {
      aggFunctions[i] = getAggFunction(aggCalls.get(i));
    }
    return aggFunctions;
  }

  private AggregationFunction<?, ?> getAggFunction(RexExpression.FunctionCall functionCall) {
    String functionName = functionCall.getFunctionName();
    List<RexExpression> operands = functionCall.getFunctionOperands();
    int numArguments = operands.size();
    if (numArguments == 0) {
      Preconditions.checkState(functionName.equals("COUNT"),
          "Aggregate function without argument must be COUNT, got: %s", functionName);
      return COUNT_STAR_AGG_FUNCTION;
    }
    List<ExpressionContext> arguments = new ArrayList<>(numArguments);
    for (RexExpression operand : operands) {
      if (operand instanceof RexExpression.InputRef) {
        RexExpression.InputRef inputRef = (RexExpression.InputRef) operand;
        arguments.add(ExpressionContext.forIdentifier(fromColIdToIdentifier(inputRef.getIndex())));
      } else {
        assert operand instanceof RexExpression.Literal;
        arguments.add(
            ExpressionContext.forLiteral(CalciteRexExpressionParser.toLiteral((RexExpression.Literal) operand)));
      }
    }
    return AggregationFunctionFactory.getAggregationFunction(
        new FunctionContext(FunctionContext.Type.AGGREGATION, functionName, arguments), true);
  }

  private static String fromColIdToIdentifier(int colId) {
    return "$" + colId;
  }

  private static int fromIdentifierToColId(String identifier) {
    Preconditions.checkArgument(identifier.charAt(0) == '$', "Got identifier not representing column index: %s",
        identifier);
    return Integer.parseInt(identifier.substring(1));
  }

  private int[] getGroupKeyIds(List<Integer> groupKeys) {
    int numKeys = groupKeys.size();
    int[] groupKeyIds = new int[numKeys];
    for (int i = 0; i < numKeys; i++) {
      groupKeyIds[i] = groupKeys.get(i);
    }
    return groupKeyIds;
  }

  static RoaringBitmap getMatchedBitmap(MseBlock.Data block, int filterArgId) {
    Preconditions.checkArgument(filterArgId >= 0, "Got negative filter argument id: %s", filterArgId);
    RoaringBitmap matchedBitmap = new RoaringBitmap();
    if (block.isRowHeap()) {
      List<Object[]> rows = block.asRowHeap().getRows();
      int numRows = rows.size();
      for (int rowId = 0; rowId < numRows; rowId++) {
        // Treat NULL filter values as non-matching (SQL WHERE clause semantics).
        Object filterValue = rows.get(rowId)[filterArgId];
        if (filterValue != null && (int) filterValue == 1) {
          matchedBitmap.add(rowId);
        }
      }
    } else {
      DataBlock dataBlock = block.asSerialized().getDataBlock();
      int numRows = dataBlock.getNumberOfRows();
      for (int rowId = 0; rowId < numRows; rowId++) {
        if (dataBlock.getInt(rowId, filterArgId) == 1) {
          matchedBitmap.add(rowId);
        }
      }
    }
    return matchedBitmap;
  }

  static Map<ExpressionContext, BlockValSet> getBlockValSetMap(AggregationFunction<?, ?> aggFunction,
      MseBlock.Data block) {
    List<ExpressionContext> expressions = aggFunction.getInputExpressions();
    int numExpressions = expressions.size();
    if (numExpressions == 0) {
      return Map.of();
    }
    DataSchema dataSchema = block.getDataSchema();
    assert dataSchema != null;
    Map<ExpressionContext, BlockValSet> blockValSetMap = new HashMap<>();
    if (block.isRowHeap()) {
      List<Object[]> rows = block.asRowHeap().getRows();
      for (ExpressionContext expression : expressions) {
        String identifier = expression.getIdentifier();
        if (identifier != null) {
          int colId = fromIdentifierToColId(identifier);
          blockValSetMap.put(expression,
              new RowBasedBlockValSet(dataSchema.getColumnDataType(colId), rows, colId, true));
        }
      }
    } else {
      DataBlock dataBlock = block.asSerialized().getDataBlock();
      for (ExpressionContext expression : expressions) {
        String identifier = expression.getIdentifier();
        if (identifier != null) {
          int colId = fromIdentifierToColId(identifier);
          blockValSetMap.put(expression, new DataBlockValSet(dataSchema.getColumnDataType(colId), dataBlock, colId));
        }
      }
    }
    return blockValSetMap;
  }

  static Map<ExpressionContext, BlockValSet> getFilteredBlockValSetMap(AggregationFunction<?, ?> aggFunction,
      MseBlock.Data block, int numMatchedRows, RoaringBitmap matchedBitmap) {
    List<ExpressionContext> expressions = aggFunction.getInputExpressions();
    int numExpressions = expressions.size();
    if (numExpressions == 0) {
      return Map.of();
    }
    DataSchema dataSchema = block.getDataSchema();
    assert dataSchema != null;
    Map<ExpressionContext, BlockValSet> blockValSetMap = new HashMap<>();
    if (block.isRowHeap()) {
      List<Object[]> rows = block.asRowHeap().getRows();
      for (ExpressionContext expression : expressions) {
        String identifier = expression.getIdentifier();
        if (identifier != null) {
          int colId = fromIdentifierToColId(identifier);
          blockValSetMap.put(expression,
              new FilteredRowBasedBlockValSet(dataSchema.getColumnDataType(colId), rows, colId, numMatchedRows,
                  matchedBitmap, true));
        }
      }
    } else {
      DataBlock dataBlock = block.asSerialized().getDataBlock();
      for (ExpressionContext expression : expressions) {
        String identifier = expression.getIdentifier();
        if (identifier != null) {
          int colId = fromIdentifierToColId(identifier);
          blockValSetMap.put(expression,
              new FilteredDataBlockValSet(block.getDataSchema().getColumnDataType(colId), dataBlock, colId,
                  numMatchedRows, matchedBitmap));
        }
      }
    }
    return blockValSetMap;
  }

  /// Returns the id of the column that holds the intermediate results of `aggFunction` in a merge block.
  static int getIntermediateResultColId(AggregationFunction<?, ?> aggFunction) {
    ExpressionContext firstArgument = aggFunction.getInputExpressions().get(0);
    Preconditions.checkState(firstArgument.getType() == ExpressionContext.Type.IDENTIFIER,
        "Expected the first argument to be IDENTIFIER, got: %s", firstArgument.getType());
    return fromIdentifierToColId(firstArgument.getIdentifier());
  }

  /// Returns the serialized data block of `block` when the intermediate results in `colId` are serialized
  /// custom objects in it, or `null` otherwise. Merging such a block with
  /// `AggregationFunctionUtils.mergeSerialized` skips deserializing each intermediate result into a separate object.
  @Nullable
  static DataBlock getSerializedIntermediateResults(MseBlock.Data block, int colId) {
    if (block.isRowHeap()) {
      return null;
    }
    DataBlock dataBlock = block.asSerialized().getDataBlock();
    ColumnDataType storedType =
        dataBlock.getDataSchema().getColumnDataType(colId).getStoredType();
    return storedType == ColumnDataType.OBJECT ? dataBlock : null;
  }

  static Object[] getIntermediateResults(AggregationFunction<?, ?> aggFunction, MseBlock.Data block, int colId) {
    int numRows = block.getNumRows();
    if (block.isRowHeap()) {
      Object[] values = new Object[numRows];
      List<Object[]> rows = block.asRowHeap().getRows();
      for (int rowId = 0; rowId < numRows; rowId++) {
        values[rowId] = rows.get(rowId)[colId];
      }
      return values;
    } else {
      return DataBlockExtractUtils.extractAggResult(block.asSerialized().getDataBlock(), colId, aggFunction);
    }
  }

  public enum StatKey implements StatMap.Key {
    EXECUTION_TIME_MS(StatMap.Type.LONG) {
      @Override
      public boolean includeDefaultInJson() {
        return true;
      }
    },
    EMITTED_ROWS(StatMap.Type.LONG) {
      @Override
      public boolean includeDefaultInJson() {
        return true;
      }
    },
    GROUPS_TRIMMED(StatMap.Type.BOOLEAN),
    NUM_GROUPS_LIMIT_REACHED(StatMap.Type.BOOLEAN),
    NUM_GROUPS_WARNING_LIMIT_REACHED(StatMap.Type.BOOLEAN),
    NUM_GROUPS(StatMap.Type.LONG) {
      @Override
      public long merge(long value1, long value2) {
        return Math.max(value1, value2);
      }
    },
    /// Allocated memory in bytes for this operator or its children in the same stage.
    ALLOCATED_MEMORY_BYTES(StatMap.Type.LONG),
    /// Time spent on GC while this operator or its children in the same stage were running.
    GC_TIME_MS(StatMap.Type.LONG),
    /// Whether a function that can answer exactly returned an approximate final result, for example a SMART function
    /// that switched to a sketch.
    APPROXIMATED_RESULT(StatMap.Type.BOOLEAN),
    SPILL_COUNT(StatMap.Type.LONG),
    SPILLED_ROWS(StatMap.Type.LONG),
    SPILLED_BYTES(StatMap.Type.LONG);

    private final StatMap.Type _type;

    StatKey(StatMap.Type type) {
      _type = type;
    }

    @Override
    public StatMap.Type getType() {
      return _type;
    }
  }

  @VisibleForTesting
  int getGroupTrimSize() {
    return _groupTrimSize;
  }

  @Override
  protected void earlyTerminate() {
    // A downstream LIMIT still drains to EOS. Check the remaining partitions for a strict group limit.
    if (_spill != null
        && (!_errorOnNumGroupsLimit || _numGroupsLimit == Integer.MAX_VALUE || _spill._manager == null)) {
      releaseBuffers();
    }
    super.earlyTerminate();
  }

  /// Only operators with an active memory budget retain the state needed to rebuild tables and restore partitions.
  /// Accessed by the operator thread.
  private final class SpillState {
    private final int[] _groupKeyIds;
    private final int[] _filterArgIds;
    private final int _maxFilterArgId;
    private final AggregateNode.AggType _aggType;
    private final PlanNode.NodeHint _hint;
    private final Map<String, String> _metadata = _context.getOpChainMetadata();
    private final long _budget;
    private final int _partitions;
    @Nullable
    private AggregationSpillManager _manager;
    private int _nextPartition;
    private int _numRestoredGroups;

    private SpillState(int[] groupKeyIds, int[] filterArgIds, int maxFilterArgId, AggregateNode.AggType aggType,
        PlanNode.NodeHint hint, long budget) {
      _groupKeyIds = groupKeyIds;
      _filterArgIds = filterArgIds;
      _maxFilterArgId = maxFilterArgId;
      _aggType = aggType;
      _hint = hint;
      _budget = budget;
      Integer partitions = QueryOptionsUtils.getMSEAggregationSpillPartitions(_metadata);
      _partitions = partitions != null ? partitions : Server.DEFAULT_MSE_AGGREGATION_SPILL_PARTITIONS;
    }

    private MultistageGroupByExecutor newInputExecutor() {
      return new MultistageGroupByExecutor(_groupKeyIds, ArrayUtils.EMPTY_INT_ARRAY, _aggFunctions, _filterArgIds,
          _maxFilterArgId, _aggType, false, _resultSchema, _metadata, _hint, Integer.MAX_VALUE, _budget);
    }

    private MultistageGroupByExecutor newMergeExecutor() {
      AggregateNode.AggType mergeAggType =
          _aggType.isOutputIntermediateFormat() ? AggregateNode.AggType.INTERMEDIATE : AggregateNode.AggType.FINAL;
      int[] spillGroupKeyIds = new int[_groupKeyIds.length];
      for (int i = 0; i < spillGroupKeyIds.length; i++) {
        spillGroupKeyIds[i] = i;
      }
      return new MultistageGroupByExecutor(spillGroupKeyIds, ArrayUtils.EMPTY_INT_ARRAY, _aggFunctions, _filterArgIds,
          _maxFilterArgId, mergeAggType, false, _resultSchema, _metadata, _hint, Integer.MAX_VALUE, 0);
    }

    private MseBlock.Eos consumeInput() {
      assert _groupByExecutor != null;
      MseBlock block = _input.nextBlock();
      while (block.isData()) {
        MseBlock.Data data = (MseBlock.Data) block;
        if (data.getNumRows() > SPILL_CHECK_ROWS) {
          // Check the budget within large blocks, even when all rows update the same group.
          int start = 0;
          while (start < data.getNumRows()) {
            int end = start + Math.min(SPILL_CHECK_ROWS, data.getNumRows() - start);
            _groupByExecutor.processBlockRange(data, start, end);
            spillIfNeeded();
            checkTerminationAndSampleUsage();
            start = end;
          }
        } else {
          _groupByExecutor.processBlock(data);
          spillIfNeeded();
        }
        checkTerminationAndSampleUsage();
        block = _input.nextBlock();
      }
      return (MseBlock.Eos) block;
    }

    private void spillIfNeeded() {
      if (_groupByExecutor.shouldSpill()) {
        spillCurrentGroups();
        _groupByExecutor = newInputExecutor();
      }
    }

    private void spillCurrentGroups() {
      assert _groupByExecutor != null;
      if (_groupByExecutor.getNumGroups() == 0) {
        return;
      }
      if (_manager == null) {
        // QueryRunner supplies the spill directory and JVM-wide disk budget.
        Path spillRoot = Path.of(_metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_DIR));
        long maxDiskBytes = Long.parseLong(_metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_DISK_BYTES));
        _manager = new AggregationSpillManager(_partitions, _groupKeyIds.length,
            _groupByExecutor.getSpillSchema(), _aggFunctions, spillRoot, maxDiskBytes);
      }
      AggregationSpillManager.SpillResult spillResult =
          _manager.spill(_groupByExecutor.getIntermediateResultIterator());
      _statMap.merge(StatKey.SPILL_COUNT, 1L);
      _statMap.merge(StatKey.SPILLED_ROWS, spillResult.rows());
      _statMap.merge(StatKey.SPILLED_BYTES, spillResult.bytes());
    }

    @Nullable
    private MseBlock.Data restoreSpillPartition(int partitionId) {
      assert _manager != null;
      if (!_manager.hasPartition(partitionId)) {
        return null;
      }
      MultistageGroupByExecutor executor = newMergeExecutor();
      _manager.consumePartition(partitionId, executor::processSpillBlock);
      int remainingGroups = _numGroupsLimit - _numRestoredGroups;
      _numRestoredGroups += Math.min(remainingGroups, executor.getNumGroups());
      recordGroupCount(executor, _numRestoredGroups);
      if (_isEarlyTerminated) {
        return null;
      }
      List<Object[]> rows = executor.getResult(remainingGroups);
      recordApproximatedResult();
      return new RowHeapDataBlock(rows, _resultSchema, _aggFunctions);
    }

    private MseBlock nextBlock() {
      while (_nextPartition < _partitions && _numRestoredGroups < _numGroupsLimit) {
        MseBlock.Data block = restoreSpillPartition(_nextPartition++);
        if (block != null) {
          return block;
        }
      }
      releaseBuffers();
      assert _eosBlock != null;
      return _eosBlock;
    }

    private void close() {
      _nextPartition = _partitions;
      if (_manager != null) {
        try {
          _manager.close();
          _manager = null;
        } catch (RuntimeException e) {
          // Keep the manager so subsequent close/cancel can retry without replacing a query error.
          LOGGER.warn("Failed to clean up aggregation spill at {}", _operatorId, e);
        }
      }
    }
  }
}
