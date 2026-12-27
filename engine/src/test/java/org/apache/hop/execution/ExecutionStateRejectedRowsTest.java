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

package org.apache.hop.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Date;
import org.apache.hop.core.json.HopJson;
import org.junit.jupiter.api.Test;

/** A pipeline run that finished without errors, but whose transforms sent rows to error hops. */
class ExecutionStateRejectedRowsTest {

  private static ExecutionState finished(long rejectedRows, boolean failed) {
    ExecutionStateBuilder builder =
        ExecutionStateBuilder.of()
            .withStatusDescription("Finished")
            .withFailed(failed)
            .withExecutionEndDate(new Date());
    if (rejectedRows > 0) {
      builder.withDetail(ExecutionState.DETAIL_REJECTED_ROWS, Long.toString(rejectedRows));
    }
    return builder.build();
  }

  @Test
  void aFinishedRunWithRejectedRowsIsMarkedButKeepsItsStatus() {
    ExecutionState state = finished(5, false);

    assertTrue(state.isFinishedWithRejectedRows());
    assertEquals(5, state.getRejectedRows());
    assertEquals("Finished", state.getStatusDescription());
  }

  @Test
  void aFailedOrRunningRunOrOneWithoutRejectedRowsIsNotMarked() {
    assertFalse(finished(5, true).isFinishedWithRejectedRows());
    assertFalse(finished(0, false).isFinishedWithRejectedRows());
    ExecutionState running = finished(5, false);
    running.setExecutionEndDate(null);
    assertFalse(running.isFinishedWithRejectedRows());
    ExecutionState garbled = finished(0, false);
    garbled.getDetails().put(ExecutionState.DETAIL_REJECTED_ROWS, "many");
    assertEquals(0, garbled.getRejectedRows());
  }

  @Test
  void aStoppedRunningOrFailedRunDidNotFinishSuccessfully() {
    assertTrue(finished(0, false).isFinishedSuccessfully());
    assertTrue(finished(5, false).isFinishedSuccessfully());
    assertFalse(finished(0, true).isFinishedSuccessfully());

    ExecutionState running = finished(0, false);
    running.setExecutionEndDate(null);
    assertFalse(running.isFinishedSuccessfully());

    // A stopped pipeline whose transforms all ended reads "Finished": only the detail tells
    ExecutionState stopped =
        ExecutionStateBuilder.of()
            .withStatusDescription("Finished")
            .withDetail(ExecutionState.DETAIL_STOPPED, "true")
            .withExecutionEndDate(new Date())
            .build();
    assertTrue(stopped.isStopped());
    assertFalse(stopped.isFinishedSuccessfully());

    // A state written before the detail existed
    ExecutionState stoppedOld = finished(0, false);
    stoppedOld.setStatusDescription("Stopped");
    assertTrue(stoppedOld.isStopped());
    assertFalse(stoppedOld.isFinishedSuccessfully());
  }

  @Test
  void theStoppedMarkIsADetailNotANewPropertyOfTheJson() throws Exception {
    ExecutionState stopped =
        ExecutionStateBuilder.of().withDetail(ExecutionState.DETAIL_STOPPED, "true").build();
    JsonNode json = HopJson.newMapper().valueToTree(stopped);

    assertEquals("true", json.get("details").get(ExecutionState.DETAIL_STOPPED).asText());
    assertFalse(json.has("stopped"), json.toString());
    assertFalse(json.has("finishedSuccessfully"), json.toString());
  }

  @Test
  void theRejectedRowsAreADetailNotANewPropertyOfTheJson() throws Exception {
    JsonNode json = HopJson.newMapper().valueToTree(finished(5, false));

    assertEquals("5", json.get("details").get(ExecutionState.DETAIL_REJECTED_ROWS).asText());
    assertFalse(json.has("rejectedRows"), json.toString());
    assertFalse(json.has("finishedWithRejectedRows"), json.toString());
  }
}
