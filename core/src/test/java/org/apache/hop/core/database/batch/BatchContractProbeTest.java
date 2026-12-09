/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.core.database.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.BatchUpdateException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

/** How the probe reads what a driver did with a batch of ten rows, bad at positions 3 and 6. */
class BatchContractProbeTest {

  private static final String FAILED = BatchUpdateException.class.getName();
  private static final int F = Statement.EXECUTE_FAILED;

  @Test
  void noFailureProvesNothing() {
    assertEquals(
        BatchFailureContract.UNKNOWN,
        BatchContractProbe.classify(new int[] {1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, null, 10));
  }

  @Test
  void countsForTheRowsBeforeTheFailureAndAPrefixKeptIsKeepsPrefix() {
    assertEquals(
        BatchFailureContract.KEEPS_PREFIX,
        BatchContractProbe.classify(new int[] {1, 1, 1}, FAILED, 3));
  }

  @Test
  void countsForEveryRowWithTheBadOnesMarkedIsMarksFailedRows() {
    assertEquals(
        BatchFailureContract.MARKS_FAILED_ROWS,
        BatchContractProbe.classify(new int[] {1, 1, 1, F, 1, 1, F, 1, 1, 1}, FAILED, 8));
  }

  @Test
  void nothingSurvivingIsLosesWholeBatchWhateverTheCounts() {
    assertEquals(
        BatchFailureContract.LOSES_WHOLE_BATCH, BatchContractProbe.classify(null, FAILED, 0));
    assertEquals(
        BatchFailureContract.LOSES_WHOLE_BATCH,
        BatchContractProbe.classify(new int[] {F, F, F, F, F, F, F, F, F, F}, FAILED, 0));
    // DuckDB 2.0: counts for the rows before the first bad one, and none of them kept.
    assertEquals(
        BatchFailureContract.LOSES_WHOLE_BATCH,
        BatchContractProbe.classify(new int[] {1, 1, 1}, FAILED, 0));
  }

  @Test
  void aPartialWriteThatFitsNoContractIsUnknown() {
    assertEquals(BatchFailureContract.UNKNOWN, BatchContractProbe.classify(null, FAILED, 5));
    assertEquals(
        BatchFailureContract.UNKNOWN, BatchContractProbe.classify(new int[] {1, 1}, FAILED, 5));
  }
}
