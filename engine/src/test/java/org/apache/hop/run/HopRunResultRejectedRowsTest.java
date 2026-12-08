/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.run;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.execution.RejectedRows;
import org.junit.jupiter.api.Test;

/** hop-run's result of a run whose rows went down error hops. */
class HopRunResultRejectedRowsTest {

  @Test
  void theResultFileHasDegradedAndTheTransformCopiesThatRejectedRows() throws Exception {
    HopRunResult result = new HopRunResult();
    result.setSuccess(true);
    result.setDegraded(true);
    result.setRejectedRows(List.of(new RejectedRows.TransformCopy("Validate", 0, 3)));

    JsonNode json = HopJson.newMapper().valueToTree(result);

    assertTrue(json.get("degraded").asBoolean());
    assertEquals("Validate", json.get("rejectedRows").get(0).get("transform").asText());
    assertEquals(0, json.get("rejectedRows").get(0).get("copy").asInt());
    assertEquals(3, json.get("rejectedRows").get(0).get("rows").asLong());
  }

  @Test
  void aNewResultIsNotDegraded() {
    JsonNode json = HopJson.newMapper().valueToTree(new HopRunResult());

    assertFalse(json.get("degraded").asBoolean());
    assertEquals(0, json.get("rejectedRows").size());
  }
}
