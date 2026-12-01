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

package org.apache.hop.vectorstore.transforms.upsert;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.vectorstore.FakeVectorStoreConnection;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class VectorStoreUpsertTest {
  private TransformMockHelper<VectorStoreUpsertMeta, VectorStoreUpsertData> helper;
  private FakeVectorStoreConnection store;
  private List<Object[]> passed;
  private List<String> diverted;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "VectorStoreUpsert", VectorStoreUpsertMeta.class, VectorStoreUpsertData.class);
    when(helper.logChannelFactory.create(any(), any())).thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
    store = new FakeVectorStoreConnection();
    passed = new ArrayList<>();
    diverted = new ArrayList<>();
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  private static VectorStoreUpsertMeta meta() {
    VectorStoreUpsertMeta meta = new VectorStoreUpsertMeta();
    meta.setDefault();
    meta.setConnection("vectors");
    meta.setDimensions("2");
    meta.setBatchSize("2");
    meta.setFieldMappings(List.of(new VectorStoreFieldMapping(" Year ", "year", true)));
    return meta;
  }

  private static IRowMeta rowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("document_id"));
    rowMeta.addValueMeta(new ValueMetaInteger("chunk_index"));
    rowMeta.addValueMeta(new ValueMetaString("chunk_text"));
    rowMeta.addValueMeta(new ValueMetaString("embedding"));
    rowMeta.addValueMeta(new ValueMetaString("year"));
    return rowMeta;
  }

  private static Object[] row(String document, Long chunk, String text, String embedding) {
    return new Object[] {document, chunk, text, embedding, "2025"};
  }

  private void run(VectorStoreUpsertMeta meta, List<Object[]> rows) throws Exception {
    VectorStoreUpsertData data = new VectorStoreUpsertData();
    VectorStoreUpsert transform =
        spy(
            new VectorStoreUpsert(
                helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline));
    assertTrue(transform.init());
    transform.setInputRowMeta(rowMeta());
    Iterator<Object[]> iterator = rows.iterator();
    doAnswer(invocation -> iterator.hasNext() ? iterator.next() : null).when(transform).getRow();
    doAnswer(invocation -> passed.add(invocation.getArgument(1)))
        .when(transform)
        .putRow(any(IRowMeta.class), any(Object[].class));
    doAnswer(
            invocation -> {
              Object[] row = invocation.getArgument(1);
              diverted.add(row[0] + "_" + row[1] + " " + invocation.getArgument(5));
              return null;
            })
        .when(transform)
        .putError(any(), any(), anyLong(), any(), any(), any());
    // Instead of opening the connection named in the metadata.
    data.connection = store;
    transform.first = false;
    data.inputRowMeta = rowMeta();
    transform.resolveFieldIndexes();
    while (transform.processRow()) {
      // drain
    }
    transform.dispose();
  }

  private List<String> passedIds() {
    return passed.stream().map(r -> r[0] + "_" + r[1]).toList();
  }

  @Test
  void testRowsPassOnInOrderAfterTheirBatch() throws Exception {
    run(
        meta(),
        List.of(
            row("a", 0L, "one", "[1,0]"),
            row("a", 1L, "two", "[0,1]"),
            row("b", 0L, "", "[1,1]"),
            row("b", 1L, "four", "[1,1]")));
    assertEquals(List.of("a_0", "a_1", "b_0", "b_1"), passedIds());
    assertEquals(List.of("upsert [a_0, a_1]", "upsert [b_1]"), store.calls);
    VectorRecord stored = store.records.get("a_0");
    assertEquals("a", stored.documentId());
    assertEquals(0L, stored.chunkIndex());
    assertEquals("one", stored.content());
    // The mapping's field name is stored trimmed and in lower case, with the stream field's type.
    assertEquals("2025", stored.metadata().get("year"));
    assertTrue(store.closed);
  }

  @Test
  void testMissingChunkIndexIsZero() throws Exception {
    run(meta(), List.<Object[]>of(row("a", null, "one", "[1,0]")));
    assertEquals(
        List.of("a"), store.records.values().stream().map(VectorRecord::documentId).toList());
    assertTrue(store.records.containsKey("a_0"));
  }

  @Test
  void testWrongDimensionsGoToTheErrorHop() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    run(meta(), List.of(row("a", 0L, "one", "[1,0]"), row("a", 1L, "two", "[1,0,0]")));
    assertEquals(List.of("a_0"), passedIds());
    assertEquals(List.of("a_1 " + VectorStoreUpsert.CODE_BEFORE_THE_STORE), diverted);
  }

  @Test
  void testWrongDimensionsStopTheTransformWithoutErrorHop() {
    assertThrows(
        HopException.class, () -> run(meta(), List.<Object[]>of(row("a", 1L, "two", "[1]"))));
  }

  @Test
  void testAFailedBatchIsWrittenOneByOne() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    store.failingWholeBatch = true;
    store.refusedIds.add("a_1");
    run(
        meta(),
        List.of(
            row("a", 0L, "one", "[1,0]"),
            row("a", 1L, "two", "[0,1]"),
            row("a", 2L, "three", "[1,1]")));
    assertEquals(List.of("a_0", "a_2"), passedIds());
    assertEquals(List.of("a_1 " + VectorStoreUpsert.CODE_REFUSED), diverted);
    assertEquals(
        List.of("upsert [a_0, a_1]", "upsert [a_0]", "upsert [a_1]", "upsert [a_2]"), store.calls);
  }

  @Test
  void testRefusedRecordsOfABatch() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    store.refusedIds.add("a_0");
    run(meta(), List.of(row("a", 0L, "one", "[1,0]"), row("a", 1L, "two", "[0,1]")));
    assertEquals(List.of("a_1"), passedIds());
    assertEquals(List.of("a_0 " + VectorStoreUpsert.CODE_REFUSED), diverted);
    assertEquals(List.of("upsert [a_0, a_1]"), store.calls);
  }

  @Test
  void testARefusedRecordStopsTheTransformWithoutErrorHop() {
    store.refusedIds.add("a_0");
    assertThrows(
        HopException.class, () -> run(meta(), List.<Object[]>of(row("a", 0L, "one", "[1,0]"))));
  }

  @Test
  void testDeletesEveryDocumentOnceBeforeItsFirstBatch() throws Exception {
    VectorStoreUpsertMeta meta = meta();
    meta.setDeleteDocumentBeforeUpsert(true);
    run(
        meta,
        List.of(
            row("a", 0L, "one", "[1,0]"),
            row("a", 1L, "two", "[0,1]"),
            row("a", 2L, "three", "[1,1]"),
            row("b", 0L, "four", "[1,1]")));
    assertEquals(
        List.of("delete [a]", "upsert [a_0, a_1]", "delete [b]", "upsert [a_2, b_0]"), store.calls);
  }

  @Test
  void testAFailedDeleteSendsTheRowsOfItsDocumentsToTheErrorHop() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    VectorStoreUpsertMeta meta = meta();
    meta.setDeleteDocumentBeforeUpsert(true);
    store.failingDeletes = true;
    run(meta, List.<Object[]>of(row("a", 0L, "one", "[1,0]")));
    assertEquals(List.of(), passedIds());
    assertEquals(List.of("a_0 " + VectorStoreUpsert.CODE_BEFORE_THE_STORE), diverted);
  }

  @Test
  void testCollectionDefinitionTakesTheTypesOfTheStreamFields() throws Exception {
    VectorStoreUpsertMeta meta = meta();
    VectorStoreUpsertData data = new VectorStoreUpsertData();
    data.collection = "chunks";
    data.dimensions = 2;
    IRowMeta rowMeta = rowMeta();
    rowMeta.removeValueMeta("year");
    rowMeta.addValueMeta(new ValueMetaInteger("year"));
    VectorStoreUpsert transform =
        new VectorStoreUpsert(
            helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline);
    VectorCollectionDefinition definition = transform.collectionDefinition(rowMeta);
    assertEquals("chunks", definition.name());
    assertEquals(2, definition.dimensions());
    assertEquals("year", definition.metadataFields().get(0).name());
    assertEquals(VectorFieldType.INTEGER, definition.metadataFields().get(0).type());
    assertTrue(definition.metadataFields().get(0).indexed());
  }
}
