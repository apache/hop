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

package org.apache.hop.pipeline.transforms.salesforce;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sforce.soap.partner.DeleteResult;
import com.sforce.soap.partner.SaveResult;
import com.sforce.soap.partner.UpsertResult;
import com.sforce.soap.partner.sobject.SObject;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.pipeline.transforms.salesforcedelete.SalesforceDelete;
import org.apache.hop.pipeline.transforms.salesforcedelete.SalesforceDeleteData;
import org.apache.hop.pipeline.transforms.salesforcedelete.SalesforceDeleteMeta;
import org.apache.hop.pipeline.transforms.salesforceinsert.SalesforceInsert;
import org.apache.hop.pipeline.transforms.salesforceinsert.SalesforceInsertData;
import org.apache.hop.pipeline.transforms.salesforceinsert.SalesforceInsertMeta;
import org.apache.hop.pipeline.transforms.salesforceupdate.SalesforceUpdate;
import org.apache.hop.pipeline.transforms.salesforceupdate.SalesforceUpdateData;
import org.apache.hop.pipeline.transforms.salesforceupdate.SalesforceUpdateMeta;
import org.apache.hop.pipeline.transforms.salesforceupsert.SalesforceUpsert;
import org.apache.hop.pipeline.transforms.salesforceupsert.SalesforceUpsertData;
import org.apache.hop.pipeline.transforms.salesforceupsert.SalesforceUpsertMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The Salesforce writers send the rows that wait in their buffer when a batch of rows is complete,
 * such as at the end of a Beam bundle, and send nothing when no row waits.
 */
class SalesforceBatchCompleteTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final int BATCH_SIZE = 10;

  private static <M extends SalesforceTransformMeta, D extends SalesforceTransformData>
      TransformMockHelper<M, D> helper(String name, Class<M> metaClass, Class<D> dataClass) {
    TransformMockHelper<M, D> smh = new TransformMockHelper<>(name, metaClass, dataClass);
    when(smh.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(smh.iLogChannel);
    return smh;
  }

  private static RowMeta oneField() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    return rowMeta;
  }

  private static SaveResult saved() {
    SaveResult result = new SaveResult();
    result.setSuccess(true);
    result.setId("001");
    return result;
  }

  @Test
  void insertSendsTheWaitingRows() throws Exception {
    TransformMockHelper<SalesforceInsertMeta, SalesforceInsertData> smh =
        helper("SalesforceInsert", SalesforceInsertMeta.class, SalesforceInsertData.class);
    try {
      doReturn(BATCH_SIZE).when(smh.iTransformMeta).getBatchSizeInt();
      SalesforceInsertData data = new SalesforceInsertData();
      SalesforceInsert transform =
          new SalesforceInsert(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);
      when(data.connection.insert(any())).thenReturn(new SaveResult[] {saved()});
      data.outputRowMeta = oneField();
      data.sfBuffer = new SObject[BATCH_SIZE];
      data.outputBuffer = new Object[BATCH_SIZE][];
      data.sfBuffer[0] = new SObject();
      data.outputBuffer[0] = new Object[] {"a"};
      data.iBufferPos = 1;

      transform.batchComplete();

      verify(data.connection).insert(any());
      assertEquals(0, data.iBufferPos);
      assertEquals(1, transform.getLinesOutput());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void insertSendsNothingWithoutWaitingRows() throws Exception {
    TransformMockHelper<SalesforceInsertMeta, SalesforceInsertData> smh =
        helper("SalesforceInsert", SalesforceInsertMeta.class, SalesforceInsertData.class);
    try {
      SalesforceInsertData data = new SalesforceInsertData();
      SalesforceInsert transform =
          new SalesforceInsert(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);

      transform.batchComplete();

      verify(data.connection, never()).insert(any());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void updateSendsTheWaitingRows() throws Exception {
    TransformMockHelper<SalesforceUpdateMeta, SalesforceUpdateData> smh =
        helper("SalesforceUpdate", SalesforceUpdateMeta.class, SalesforceUpdateData.class);
    try {
      doReturn(BATCH_SIZE).when(smh.iTransformMeta).getBatchSizeInt();
      SalesforceUpdateData data = new SalesforceUpdateData();
      SalesforceUpdate transform =
          new SalesforceUpdate(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);
      when(data.connection.update(any())).thenReturn(new SaveResult[] {saved()});
      data.outputRowMeta = oneField();
      data.sfBuffer = new SObject[BATCH_SIZE];
      data.outputBuffer = new Object[BATCH_SIZE][];
      data.sfBuffer[0] = new SObject();
      data.outputBuffer[0] = new Object[] {"a"};
      data.iBufferPos = 1;

      transform.batchComplete();

      verify(data.connection).update(any());
      assertEquals(0, data.iBufferPos);
      assertEquals(1, transform.getLinesUpdated());
      // The buffer is full size again for the next rows
      assertEquals(BATCH_SIZE, data.sfBuffer.length);
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void updateSendsNothingWithoutWaitingRows() throws Exception {
    TransformMockHelper<SalesforceUpdateMeta, SalesforceUpdateData> smh =
        helper("SalesforceUpdate", SalesforceUpdateMeta.class, SalesforceUpdateData.class);
    try {
      SalesforceUpdateData data = new SalesforceUpdateData();
      SalesforceUpdate transform =
          new SalesforceUpdate(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);

      transform.batchComplete();

      verify(data.connection, never()).update(any());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void upsertSendsTheWaitingRows() throws Exception {
    TransformMockHelper<SalesforceUpsertMeta, SalesforceUpsertData> smh =
        helper("SalesforceUpsert", SalesforceUpsertMeta.class, SalesforceUpsertData.class);
    try {
      doReturn(BATCH_SIZE).when(smh.iTransformMeta).getBatchSizeInt();
      doReturn("Id").when(smh.iTransformMeta).getUpsertField();
      SalesforceUpsertData data = new SalesforceUpsertData();
      SalesforceUpsert transform =
          new SalesforceUpsert(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);
      UpsertResult created = new UpsertResult();
      created.setSuccess(true);
      created.setCreated(true);
      created.setId("001");
      when(data.connection.upsert(anyString(), any())).thenReturn(new UpsertResult[] {created});
      data.outputRowMeta = oneField();
      data.sfBuffer = new SObject[BATCH_SIZE];
      data.outputBuffer = new Object[BATCH_SIZE][];
      data.sfBuffer[0] = new SObject();
      data.outputBuffer[0] = new Object[] {"a"};
      data.iBufferPos = 1;

      transform.batchComplete();

      verify(data.connection).upsert(anyString(), any());
      assertEquals(0, data.iBufferPos);
      assertEquals(1, transform.getLinesOutput());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void upsertSendsNothingWithoutWaitingRows() throws Exception {
    TransformMockHelper<SalesforceUpsertMeta, SalesforceUpsertData> smh =
        helper("SalesforceUpsert", SalesforceUpsertMeta.class, SalesforceUpsertData.class);
    try {
      SalesforceUpsertData data = new SalesforceUpsertData();
      SalesforceUpsert transform =
          new SalesforceUpsert(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);

      transform.batchComplete();

      verify(data.connection, never()).upsert(any(), any());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void deleteSendsTheWaitingIds() throws Exception {
    TransformMockHelper<SalesforceDeleteMeta, SalesforceDeleteData> smh =
        helper("SalesforceDelete", SalesforceDeleteMeta.class, SalesforceDeleteData.class);
    try {
      doReturn(BATCH_SIZE).when(smh.iTransformMeta).getBatchSizeInt();
      SalesforceDeleteData data = new SalesforceDeleteData();
      SalesforceDelete transform =
          new SalesforceDelete(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);
      DeleteResult deleted = new DeleteResult();
      deleted.setSuccess(true);
      when(data.connection.delete(any())).thenReturn(new DeleteResult[] {deleted});
      data.outputRowMeta = oneField();
      data.deleteId = new String[BATCH_SIZE];
      data.outputBuffer = new Object[BATCH_SIZE][];
      data.deleteId[0] = "001";
      data.outputBuffer[0] = new Object[] {"a"};
      data.iBufferPos = 1;

      transform.batchComplete();

      verify(data.connection).delete(new String[] {"001"});
      assertEquals(0, data.iBufferPos);
      assertEquals(1, transform.getLinesOutput());
    } finally {
      smh.cleanUp();
    }
  }

  @Test
  void deleteSendsNothingWithoutWaitingIds() throws Exception {
    TransformMockHelper<SalesforceDeleteMeta, SalesforceDeleteData> smh =
        helper("SalesforceDelete", SalesforceDeleteMeta.class, SalesforceDeleteData.class);
    try {
      SalesforceDeleteData data = new SalesforceDeleteData();
      SalesforceDelete transform =
          new SalesforceDelete(
              smh.transformMeta, smh.iTransformMeta, data, 0, smh.pipelineMeta, smh.pipeline);
      data.connection = mock(SalesforceConnection.class);

      transform.batchComplete();

      verify(data.connection, never()).delete(any());
    } finally {
      smh.cleanUp();
    }
  }
}
