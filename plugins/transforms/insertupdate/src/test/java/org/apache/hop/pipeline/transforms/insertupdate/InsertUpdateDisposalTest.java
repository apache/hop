/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.pipeline.transforms.insertupdate;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class InsertUpdateDisposalTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void disposeClosesOnlyOwnedStatementsAfterCommitFailure(boolean replaced) throws Exception {
    final var helper =
        new TransformMockHelper<>("insertupdate", InsertUpdateMeta.class, InsertUpdateData.class);
    try {
      when(helper.logChannelFactory.create(any(), any())).thenReturn(helper.iLogChannel);
      final var data = new InsertUpdateData();
      data.db = mock(Database.class);
      data.prepStatementLookup = mock(PreparedStatement.class);
      data.prepStatementUpdate = mock(PreparedStatement.class);
      final var original = mock(PreparedStatement.class);
      final var insert = replaced ? mock(PreparedStatement.class) : original;
      final var insertBatch = mock(RecoverableBatch.class);
      final var updateBatch = mock(MultiRowBatch.class);
      data.insertBatch = insertBatch;
      data.updateBatch = updateBatch;
      when(insertBatch.getStatement()).thenReturn(insert);
      when(data.db.getPrepStatementInsert()).thenReturn(original);
      final var db = data.db;
      doThrow(new HopDatabaseException("commit failed")).when(db).commit();
      doThrow(new IllegalStateException("driver close failed"))
          .when(db)
          .closePreparedStatement(data.prepStatementLookup);

      new InsertUpdate(
              helper.transformMeta,
              new InsertUpdateMeta(),
              data,
              0,
              helper.pipelineMeta,
              helper.pipeline)
          .dispose();

      final var order = inOrder(db, updateBatch);
      order.verify(db).commit();
      order.verify(updateBatch).close();
      if (replaced) {
        order.verify(db).closePreparedStatement(insert);
      }
      order.verify(db).closePreparedStatement(data.prepStatementLookup);
      order.verify(db).closePreparedStatement(data.prepStatementUpdate);
      order.verify(db).disconnect();
      verify(db, never()).closePreparedStatement(original);
    } finally {
      helper.cleanUp();
    }
  }
}
