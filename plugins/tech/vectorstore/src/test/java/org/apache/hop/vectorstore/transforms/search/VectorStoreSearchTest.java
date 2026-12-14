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

package org.apache.hop.vectorstore.transforms.search;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.vectorstore.FakeVectorStoreConnection;
import org.apache.hop.vectorstore.util.VectorStoreReturnField;
import org.apache.hop.vectorstore.util.VectorStoreSearchFilter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class VectorStoreSearchTest {
  private TransformMockHelper<VectorStoreSearchMeta, VectorStoreSearchData> helper;
  private FakeVectorStoreConnection store;
  private List<Object[]> output;
  private List<Object[]> errors;
  private IRowMeta outputRowMeta;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "VectorStoreSearch", VectorStoreSearchMeta.class, VectorStoreSearchData.class);
    when(helper.logChannelFactory.create(any(), any())).thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
    store = new FakeVectorStoreConnection();
    store.hits =
        List.of(
            new VectorSearchHit("a_0", "a", 0L, "one", 0.9, Map.of("year", 2024L)),
            new VectorSearchHit("a_1", "a", 1L, "two", 0.4, Map.of("year", "2025")));
    output = new ArrayList<>();
    errors = new ArrayList<>();
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  private static VectorStoreSearchMeta meta() {
    VectorStoreSearchMeta meta = new VectorStoreSearchMeta();
    meta.setDefault();
    meta.setConnection("vectors");
    meta.setFilters(
        List.of(
            new VectorStoreSearchFilter("category", "category", true),
            new VectorStoreSearchFilter("chunk_index", "chunk", false)));
    meta.setReturnFields(List.of(new VectorStoreReturnField("year", "", VectorFieldType.INTEGER)));
    return meta;
  }

  private static IRowMeta rowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("embedding"));
    rowMeta.addValueMeta(new ValueMetaString("category"));
    rowMeta.addValueMeta(new ValueMetaString("chunk"));
    return rowMeta;
  }

  private Map<String, Object> run(VectorStoreSearchMeta meta, List<Object[]> rows)
      throws Exception {
    return run(meta, rows, rowMeta());
  }

  private Map<String, Object> run(
      VectorStoreSearchMeta meta, List<Object[]> rows, IRowMeta inputRowMeta) throws Exception {
    VectorStoreSearchData data = new VectorStoreSearchData();
    VectorStoreSearch transform =
        spy(
            new VectorStoreSearch(
                helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline));
    assertTrue(transform.init());
    final var attributes = ExecutionAttributes.snapshot(transform);
    transform.setInputRowMeta(inputRowMeta);
    Iterator<Object[]> iterator = rows.iterator();
    doAnswer(invocation -> iterator.hasNext() ? iterator.next() : null).when(transform).getRow();
    doAnswer(
            invocation -> {
              outputRowMeta = invocation.getArgument(0);
              return output.add(invocation.getArgument(1));
            })
        .when(transform)
        .putRow(any(IRowMeta.class), any(Object[].class));
    doAnswer(invocation -> errors.add(invocation.getArgument(1)))
        .when(transform)
        .putError(any(), any(), anyLong(), any(), any(), any());
    transform.first = false;
    data.inputRowMeta = inputRowMeta;
    data.outputRowMeta = inputRowMeta.clone();
    meta.getFields(data.outputRowMeta, "search", null, null, new Variables(), null);
    transform.resolveFields();
    data.connection = store;
    while (transform.processRow()) {
      // drain
    }
    transform.dispose();
    return attributes;
  }

  private Object field(int row, String name) {
    return output.get(row)[outputRowMeta.indexOfValue(name)];
  }

  @Test
  void testARowPerHitWithTheMatchFields() throws Exception {
    final var attributes = run(meta(), List.<Object[]>of(new Object[] {"[1,0]", "news", "3"}));
    assertEquals(5L, attributes.get("hop.vectorstore.search.top_k"));
    assertFalse(attributes.containsKey("hop.vectorstore.search.min_score"));
    assertEquals(2, output.size());
    assertEquals("a_0", field(0, "match_id"));
    assertEquals("a", field(0, "match_document_id"));
    assertEquals(0L, field(0, "match_chunk_index"));
    assertEquals("one", field(0, "match_content"));
    assertEquals(0.9, field(0, "match_score"));
    assertEquals(2024L, field(0, "year"));
    // Converted to the type of the returned field.
    assertEquals(2025L, field(1, "year"));
    assertEquals("news", field(0, "category"));

    VectorSearchRequest request = store.searches.get(0);
    assertArrayEquals(new float[] {1f, 0f}, request.vector());
    assertEquals(5, request.topK());
    assertEquals(
        List.of(
            new VectorFilter("category", VectorFieldType.STRING, "news"),
            new VectorFilter("chunk_index", VectorFieldType.INTEGER, 3L)),
        request.filters());
  }

  @Test
  void testMinimumScoreAppliesAfterTheTopK() throws Exception {
    VectorStoreSearchMeta meta = meta();
    meta.setMinScore("0.5");
    final var attributes = run(meta, List.<Object[]>of(new Object[] {"[1,0]", "news", "3"}));
    assertEquals(0.5, attributes.get("hop.vectorstore.search.min_score"));
    assertEquals(1, output.size());
    assertEquals("a_0", field(0, "match_id"));
  }

  @Test
  void testSkipIfEmptyLeavesTheFilterOut() throws Exception {
    run(meta(), List.<Object[]>of(new Object[] {"[1,0]", null, "3"}));
    assertEquals(
        List.of(new VectorFilter("chunk_index", VectorFieldType.INTEGER, 3L)),
        store.searches.get(0).filters());
  }

  @Test
  void testAnEmptyFilterValueMatchesNothing() throws Exception {
    run(meta(), List.<Object[]>of(new Object[] {"[1,0]", "news", null}));
    assertTrue(store.searches.isEmpty());
    assertEquals(1, output.size());
    assertNull(field(0, "match_id"));
  }

  @Test
  void testARowWithoutEmbeddingHasNoMatch() throws Exception {
    run(meta(), List.<Object[]>of(new Object[] {null, "news", "3"}));
    assertTrue(store.searches.isEmpty());
    assertEquals(1, output.size());
  }

  @Test
  void testDropsRowsWithoutMatchWhenAsked() throws Exception {
    VectorStoreSearchMeta meta = meta();
    meta.setEatingRowOnNoMatch(true);
    store.hits = List.of();
    run(meta, List.<Object[]>of(new Object[] {"[1,0]", "news", "3"}));
    assertTrue(output.isEmpty());
  }

  @Test
  void testReturnAndMatchFieldsNamedLikeAnInputFieldKeepTheInputValue() throws Exception {
    // category is a filter and a return field with an empty output name, and the score goes to
    // chunk, another input field: getFields() appends them as category_1 and chunk_1.
    VectorStoreSearchMeta meta = meta();
    meta.setResultScoreField("chunk");
    meta.setReturnFields(
        List.of(
            new VectorStoreReturnField("category", "", VectorFieldType.STRING),
            new VectorStoreReturnField("year", "", VectorFieldType.INTEGER)));
    store.hits =
        List.of(
            new VectorSearchHit(
                "a_0", "a", 0L, "one", 0.9, Map.of("category", "sport", "year", 2024L)));
    run(meta, List.<Object[]>of(new Object[] {"[1,0]", "news", "3"}));

    assertEquals(
        List.of(
            "embedding",
            "category",
            "chunk",
            "match_id",
            "match_document_id",
            "match_chunk_index",
            "match_content",
            "chunk_1",
            "category_1",
            "year"),
        List.of(outputRowMeta.getFieldNames()));
    assertEquals("news", field(0, "category"));
    assertEquals("sport", field(0, "category_1"));
    assertEquals("3", field(0, "chunk"));
    assertEquals(0.9, field(0, "chunk_1"));
    assertEquals(2024L, field(0, "year"));
    assertEquals(
        List.of(
            new VectorFilter("category", VectorFieldType.STRING, "news"),
            new VectorFilter("chunk_index", VectorFieldType.INTEGER, 3L)),
        store.searches.get(0).filters());
  }

  @Test
  void testAFilterConvertsTheStreamValueToItsType() throws Exception {
    // year was stored as an Integer: a Number 2025.0 and a String "2025" both look for 2025.
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("embedding"));
    rowMeta.addValueMeta(new ValueMetaNumber("year_number"));
    rowMeta.addValueMeta(new ValueMetaString("year_text"));
    for (String streamField : List.of("year_number", "year_text")) {
      VectorStoreSearchMeta meta = meta();
      meta.setFilters(
          List.of(
              new VectorStoreSearchFilter("year", streamField, false, VectorFieldType.INTEGER)));
      store.searches.clear();
      run(meta, List.<Object[]>of(new Object[] {"[1,0]", 2025.0, "2025"}), rowMeta);
      assertEquals(
          List.of(new VectorFilter("year", VectorFieldType.INTEGER, 2025L)),
          store.searches.get(0).filters(),
          streamField);
    }
  }

  @Test
  void testAFilterWithoutTypeTakesTheTypeOfTheStreamField() throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("embedding"));
    rowMeta.addValueMeta(new ValueMetaNumber("score"));
    VectorStoreSearchMeta meta = meta();
    meta.setFilters(List.of(new VectorStoreSearchFilter("rating", "score", false)));
    run(meta, List.<Object[]>of(new Object[] {"[1,0]", 4.5}), rowMeta);
    assertEquals(
        List.of(new VectorFilter("rating", VectorFieldType.NUMBER, 4.5)),
        store.searches.get(0).filters());
  }

  @Test
  void testAFilterValueThatCanNotBeConvertedFailsTheRow() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    VectorStoreSearchMeta meta = meta();
    meta.setFilters(
        List.of(new VectorStoreSearchFilter("year", "category", false, VectorFieldType.INTEGER)));
    run(meta, List.<Object[]>of(new Object[] {"[1,0]", "n/a", "3"}));
    assertTrue(store.searches.isEmpty());
    assertTrue(output.isEmpty());
    assertEquals(1, errors.size());
  }

  @Test
  void testAHitThatCanNotBeConvertedSendsOnlyTheInputRowToTheErrorHop() throws Exception {
    // The third hit has a year that is not a number: none of the matches go to the output.
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    store.hits =
        List.of(
            new VectorSearchHit("a_0", "a", 0L, "one", 0.9, Map.of("year", 2024L)),
            new VectorSearchHit("a_1", "a", 1L, "two", 0.8, Map.of("year", 2025L)),
            new VectorSearchHit("a_2", "a", 2L, "three", 0.7, Map.of("year", "n/a")));
    run(meta(), List.<Object[]>of(new Object[] {"[1,0]", "news", "3"}));
    assertTrue(output.isEmpty(), output.size() + " match rows went to the output");
    assertEquals(1, errors.size());
    assertEquals("news", errors.get(0)[1]);
  }

  @Test
  void testOutputFieldTypes() throws Exception {
    IRowMeta row = new RowMeta();
    row.addValueMeta(new ValueMetaInteger("x"));
    meta().getFields(row, "search", null, null, new Variables(), null);
    assertEquals(
        List.of(
            "x",
            "match_id",
            "match_document_id",
            "match_chunk_index",
            "match_content",
            "match_score",
            "year"),
        List.of(row.getFieldNames()));
    assertEquals("Integer", row.searchValueMeta("match_chunk_index").getTypeDesc());
    assertEquals("Number", row.searchValueMeta("match_score").getTypeDesc());
    assertEquals("Integer", row.searchValueMeta("year").getTypeDesc());
  }
}
