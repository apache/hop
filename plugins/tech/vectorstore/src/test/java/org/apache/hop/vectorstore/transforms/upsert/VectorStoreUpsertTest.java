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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.vectorstore.FakeVectorStoreConnection;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;
import org.apache.hop.workflow.engines.local.LocalWorkflowEngine;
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
    Iterator<Object[]> iterator = rows.iterator();
    runWithRows(meta, () -> iterator.hasNext() ? iterator.next() : null);
  }

  private void runWithRows(VectorStoreUpsertMeta meta, Supplier<Object[]> rows) throws Exception {
    VectorStoreUpsertData data = new VectorStoreUpsertData();
    VectorStoreUpsert transform =
        spy(
            new VectorStoreUpsert(
                helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline));
    assertTrue(transform.init());
    transform.setInputRowMeta(rowMeta());
    doAnswer(invocation -> rows.get()).when(transform).getRow();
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
  void testANullChunkIndexGoesToTheErrorHop() throws Exception {
    // <document ID>_0 would overwrite the real chunk 0 of the document.
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    run(meta(), List.of(row("a", 0L, "one", "[1,0]"), row("a", null, "two", "[0,1]")));
    assertEquals(List.of("a_0"), passedIds());
    assertEquals(List.of("a_null " + VectorStoreUpsert.CODE_BEFORE_THE_STORE), diverted);
    assertEquals("one", store.records.get("a_0").content());
  }

  @Test
  void testANullChunkIndexWithAnIdFieldIsZero() throws Exception {
    VectorStoreUpsertMeta meta = meta();
    meta.setIdField("chunk_text");
    run(meta, List.<Object[]>of(row("a", null, "one", "[1,0]")));
    assertEquals(0L, store.records.get("one").chunkIndex());
  }

  @Test
  void testNoChunkIndexFieldAndNoIdFieldStops() {
    VectorStoreUpsertMeta meta = meta();
    meta.setChunkIndexField("");
    HopException e =
        assertThrows(
            HopException.class,
            () -> run(meta, List.of(row("a", 0L, "one", "[1,0]"), row("a", 1L, "two", "[0,1]"))));
    assertTrue(e.getMessage().contains("chunk index field"), e.getMessage());
    assertTrue(store.calls.isEmpty());
  }

  @Test
  void testRowsWithoutRecordCountTowardsTheBatch() throws Exception {
    // Batch size 2: one record, then rows without content. They used to wait until the end.
    List<Object[]> rows =
        List.of(
            row("a", 0L, "one", "[1,0]"),
            row("x", 0L, null, "[1,0]"),
            row("y", 0L, null, "[1,0]"),
            row("z", 0L, null, "[1,0]"));
    List<Integer> passedBeforeEachRow = new ArrayList<>();
    Iterator<Object[]> iterator = rows.iterator();
    runWithRows(
        meta(),
        () -> {
          passedBeforeEachRow.add(passed.size());
          return iterator.hasNext() ? iterator.next() : null;
        });
    // After the second row the batch is full: a_0 and x_0 go on before the third row is read.
    assertEquals(List.of(0, 0, 2, 3, 4), passedBeforeEachRow);
    assertEquals(List.of("a_0", "x_0", "y_0", "z_0"), passedIds());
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

  /** Runs the first row through processRow() as the engine does, connection and all. */
  private HopException firstRowFails(VectorStoreUpsertMeta meta) throws Exception {
    VectorStoreUpsert transform =
        spy(
            new VectorStoreUpsert(
                helper.transformMeta,
                meta,
                new VectorStoreUpsertData(),
                0,
                helper.pipelineMeta,
                helper.pipeline));
    assertTrue(transform.init());
    transform.setInputRowMeta(rowMeta());
    doAnswer(invocation -> row("a", 0L, "one", "[1,0]")).when(transform).getRow();
    return assertThrows(HopException.class, transform::processRow);
  }

  @Test
  void testDeleteBeforeUpsertStopsInAPartitionOfADistributedEngine() throws Exception {
    VectorStoreUpsertMeta meta = meta();
    meta.setDeleteDocumentBeforeUpsert(true);
    // What the native Spark and Beam engines set on the pipeline of every partition or bundle.
    helper.pipeline.setPreparingTransformsOnce(false);
    HopException e = firstRowFails(meta);
    assertTrue(e.getMessage().contains("native Spark and Beam"), e.getMessage());
    assertTrue(store.calls.isEmpty());
  }

  @Test
  void testDeleteBeforeUpsertStopsWithSeveralCopies() throws Exception {
    VectorStoreUpsertMeta meta = meta();
    meta.setDeleteDocumentBeforeUpsert(true);
    when(helper.transformMeta.getCopies(any())).thenReturn(2);
    HopException e = firstRowFails(meta);
    assertTrue(e.getMessage().contains("single copy"), e.getMessage());
    assertTrue(store.calls.isEmpty());
  }

  @Test
  void testDistributedPartitionIsFoundThroughParentPipelinesAndWorkflows() {
    LocalPipelineEngine partition = new LocalPipelineEngine();
    partition.setPreparingTransformsOnce(false);
    // A mapping in the partition, and a pipeline run by a workflow run by that mapping.
    LocalPipelineEngine mapping = new LocalPipelineEngine();
    mapping.setParentPipeline(partition);
    LocalWorkflowEngine workflow = new LocalWorkflowEngine();
    workflow.setParentPipeline(mapping);
    LocalPipelineEngine pipelineOfWorkflow = new LocalPipelineEngine();
    pipelineOfWorkflow.setParentWorkflow(workflow);

    assertTrue(VectorStoreUpsert.isInDistributedPartition(partition));
    assertTrue(VectorStoreUpsert.isInDistributedPartition(mapping));
    assertTrue(VectorStoreUpsert.isInDistributedPartition(pipelineOfWorkflow));

    LocalPipelineEngine local = new LocalPipelineEngine();
    LocalPipelineEngine localMapping = new LocalPipelineEngine();
    localMapping.setParentPipeline(local);
    assertFalse(VectorStoreUpsert.isInDistributedPartition(local));
    assertFalse(VectorStoreUpsert.isInDistributedPartition(localMapping));
    assertFalse(VectorStoreUpsert.isInDistributedPartition(null));
  }

  @Test
  void testCheckSaysDeleteBeforeUpsertIsForTheHopEngineOnly() {
    VectorStoreUpsertMeta meta = meta();
    meta.setCollection("docs");
    meta.setDeleteDocumentBeforeUpsert(true);
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        null,
        helper.transformMeta,
        rowMeta(),
        new String[0],
        new String[0],
        null,
        new Variables(),
        null);
    assertTrue(
        remarks.stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_COMMENT
                        && r.getText().contains("native Spark and Beam")),
        remarks.toString());
  }

  @Test
  void testPrepareOnceTakesTheFieldsTheEngineSets() throws Exception {
    // On Spark and Beam the driver runs the transform in a pipeline of its own: no previous
    // transforms there. TransformPrepareOnce sets the fields of the real pipeline instead.
    when(helper.pipelineMeta.getPrevTransformFields(any(), any(TransformMeta.class)))
        .thenReturn(new RowMeta());
    VectorStoreUpsertMeta meta = meta();
    meta.setCollection("chunks");
    VectorStoreUpsert transform =
        spy(
            new VectorStoreUpsert(
                helper.transformMeta,
                meta,
                new VectorStoreUpsertData(),
                0,
                helper.pipelineMeta,
                helper.pipeline));
    assertTrue(transform.init());
    doReturn(store).when(transform).openConnection();
    IRowMeta rowMeta = rowMeta();
    rowMeta.removeValueMeta("year");
    rowMeta.addValueMeta(new ValueMetaInteger("year"));
    transform.setInputRowMeta(rowMeta);

    transform.prepareOnce();

    assertEquals(VectorFieldType.INTEGER, store.definitions.get(0).metadataFields().get(0).type());
  }

  @Test
  void testCheckWantsAChunkIndexFieldWithoutIdField() {
    VectorStoreUpsertMeta meta = meta();
    meta.setCollection("docs");
    meta.setChunkIndexField("");
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        null,
        helper.transformMeta,
        rowMeta(),
        new String[0],
        new String[0],
        null,
        new Variables(),
        null);
    assertTrue(
        remarks.stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && r.getText().contains("chunk index field")),
        remarks.toString());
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
