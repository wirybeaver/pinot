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
package org.apache.pinot.query.runtime;

import java.util.Map;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


/// Tests server-owned query metadata consolidation.
public class QueryRunnerMetadataTest {
  @Test
  public void testServerSpillGateOverridesUserMetadata() {
    Map<String, String> untrusted = Map.of(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED, "true");
    QueryRunner queryRunner = new QueryRunner();
    queryRunner.initAggregationSpillConfig(new PinotConfiguration());
    Map<String, String> metadata = queryRunner.consolidateMetadata(untrusted, untrusted);

    assertEquals(metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED), "false");
  }

  @Test
  public void testSpillLocationAndDiskBudgetAreServerOwned() {
    QueryRunner queryRunner = new QueryRunner();
    queryRunner.initAggregationSpillConfig(new PinotConfiguration(Map.of(
        Server.CONFIG_OF_MSE_AGGREGATION_SPILL_ENABLED, true,
        Server.CONFIG_OF_MSE_AGGREGATION_SPILL_DIR, "/srv/pinot-spill",
        Server.CONFIG_OF_MSE_AGGREGATION_SPILL_MAX_DISK_BYTES, 1024)));
    Map<String, String> untrusted = Map.of(
        QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED, "false",
        QueryOptionKey.MSE_AGGREGATION_SPILL_DIR, "/tmp/untrusted",
        QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_DISK_BYTES, "100000");

    Map<String, String> metadata = queryRunner.consolidateMetadata(untrusted, untrusted);

    assertEquals(metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_ENABLED), "true");
    assertEquals(metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_DIR), "/srv/pinot-spill");
    assertEquals(metadata.get(QueryOptionKey.MSE_AGGREGATION_SPILL_MAX_DISK_BYTES), "1024");
  }
}
