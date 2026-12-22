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

package org.apache.hop.pipeline.transforms.combinationlookup;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hop.core.database.Database;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Combination lookup/update commits the combinations it inserted when a batch of rows is complete,
 * such as at the end of a Beam bundle, because a Beam worker may never dispose the transform.
 */
class CombinationLookupBatchCompleteTest {

  private TransformMockHelper<CombinationLookupMeta, CombinationLookupData> mockHelper;
  private CombinationLookupData data;
  private Database db;
  private CombinationLookup transform;

  @BeforeEach
  void setUp() {
    mockHelper =
        new TransformMockHelper<>(
            "Combination lookup/update", CombinationLookupMeta.class, CombinationLookupData.class);
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
    data = new CombinationLookupData();
    db = mock(Database.class);
    when(db.isAutoCommit()).thenReturn(false);
    data.db = db;
    transform =
        new CombinationLookup(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            data,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  @Test
  void aCompletedBatchCommitsTheInsertedCombinations() throws Exception {
    transform.batchComplete();

    verify(db).commit();
    verify(db, never()).rollback();
    verify(db, never()).disconnect();
  }

  @Test
  void aCompletedBatchAfterAnErrorCommitsNothing() throws Exception {
    transform.setErrors(1);

    transform.batchComplete();

    verify(db, never()).commit();
  }

  @Test
  void aCompletedBatchInAutoCommitCommitsNothing() throws Exception {
    when(db.isAutoCommit()).thenReturn(true);

    transform.batchComplete();

    verify(db, never()).commit();
  }

  @Test
  void aCompletedBatchWithoutAConnectionDoesNothing() throws Exception {
    data.db = null;

    transform.batchComplete();

    verify(db, never()).commit();
  }
}
