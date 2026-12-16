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

import it.unimi.dsi.fastutil.Hash;
import it.unimi.dsi.fastutil.HashCommon;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.ObjectGroupByResultHolder;
import org.apache.pinot.query.runtime.operator.groupby.GroupIdGenerator;


/// Estimates one input table's retained bytes. Confined to the executor thread. Group ids are assigned before
/// aggregation, so the first lookup in a batch sees the old state even for functions that mutate it in place.
final class SpillMemoryTracker implements GroupIdGenerator {
  private final GroupIdGenerator _delegate;
  private final long _budget;
  private final AggregationFunction<?, ?>[] _functions;
  private final GroupByResultHolder[] _holders;
  private final List<Object[]> _merged;
  private final IntOpenHashSet _touched = new IntOpenHashSet();
  private int _numGroups;
  private int _capacity;
  private long _payloadBytes;

  SpillMemoryTracker(GroupIdGenerator delegate, long budget, int initialCapacity,
      AggregationFunction<?, ?>[] functions, @Nullable GroupByResultHolder[] holders, @Nullable List<Object[]> merged) {
    _delegate = delegate;
    _budget = budget;
    _capacity = initialCapacity;
    _functions = functions;
    _holders = holders;
    _merged = merged;
  }

  @Override
  public int getGroupId(Object key) {
    int id = _delegate.getGroupId(key);
    if (id != INVALID_ID && _touched.add(id)) {
      if (id == _numGroups) {
        _numGroups++;
        // Primitive keys are already accounted for in the hash table slots.
        if (!(key instanceof Number)) {
          _payloadBytes += AggregationFunctionUtils.estimateRetainedBytes(key);
        }
      } else {
        _payloadBytes -= stateBytes(id);
      }
    }
    return id;
  }

  private long stateBytes(int id) {
    long bytes = 0;
    for (int i = 0; i < _functions.length; i++) {
      Object state;
      if (_merged != null) {
        state = _merged.get(id)[i];
      } else if (_holders[i] instanceof ObjectGroupByResultHolder) {
        state = _holders[i].getResult(id);
      } else {
        continue;
      }
      if (state != null) {
        bytes += _functions[i].estimateGroupStateBytes(state);
      }
    }
    return bytes;
  }

  boolean finishBatch() {
    for (var ids = _touched.iterator(); ids.hasNext(); ) {
      _payloadBytes += stateBytes(ids.nextInt());
    }
    _touched.clear();
    // Estimate fastutil slots as a key/reference and an int id. Holders grow geometrically. Merge stores
    // one array per group instead of one array per function.
    if (_numGroups > _capacity) {
      _capacity = Math.max(_numGroups, _capacity * 2);
    }
    long tableBytes = (long) HashCommon.arraySize(_capacity, Hash.DEFAULT_LOAD_FACTOR) * (Long.BYTES + Integer.BYTES);
    long holderBytes = _merged == null
        ? (long) _capacity * _functions.length * Long.BYTES
        : (long) _capacity * Long.BYTES + _numGroups * (16L + 8L * _functions.length);
    return _numGroups > 0 && tableBytes + holderBytes + _payloadBytes >= _budget;
  }

  @Override
  public int getNumGroups() {
    return _numGroups;
  }

  @Override
  public Iterator<GroupKey> getGroupKeyIterator(int numColumns) {
    return _delegate.getGroupKeyIterator(numColumns);
  }
}
