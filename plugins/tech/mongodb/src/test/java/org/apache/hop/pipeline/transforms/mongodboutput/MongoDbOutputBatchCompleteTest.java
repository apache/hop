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

package org.apache.hop.pipeline.transforms.mongodboutput;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mongo.MongoDbException;
import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * MongoDB output writes the documents of its current batch when a batch of rows is complete, such
 * as at the end of a Beam bundle, and writes nothing when no document waits.
 */
class MongoDbOutputBatchCompleteTest {

  private MongoDbOutput output;

  @BeforeEach
  void setUp() throws Exception {
    output = mock(MongoDbOutput.class);
    doCallRealMethod().when(output).batchComplete();
  }

  @Test
  void aCompletedBatchWritesTheWaitingDocuments() throws Exception {
    output.batch = new ArrayList<>(List.of(new Document("a", 1)));

    output.batchComplete();

    verify(output, times(1)).doBatch();
  }

  @Test
  void aCompletedBatchWithoutDocumentsWritesNothing() throws Exception {
    output.batch = new ArrayList<>();

    output.batchComplete();

    verify(output, never()).doBatch();
  }

  @Test
  void aCompletedBatchBeforeTheFirstRowWritesNothing() throws Exception {
    output.batchComplete();

    verify(output, never()).doBatch();
  }

  @Test
  void aFailedWriteFailsTheBatch() throws Exception {
    output.batch = new ArrayList<>(List.of(new Document("a", 1)));
    doThrow(new MongoDbException("down")).when(output).doBatch();

    assertThrows(HopException.class, () -> output.batchComplete());
  }
}
