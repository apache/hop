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

package org.apache.hop.core.vectorstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.Test;

/**
 * The behaviour every vector store type shares. An integration test of a vector store type extends
 * it and opens connections to a real server: the same records, filters and scores on every store.
 */
public abstract class VectorStoreConformance {
  private static final double TOLERANCE = 1e-4;

  /** Open a new connection to the vector store under test. */
  protected abstract IVectorStoreConnection connect() throws HopException;

  /** A collection name that no other test uses. */
  protected abstract String newCollectionName(String prefix);

  /** True when the store fixes the distance metric of a collection when it is created. */
  protected boolean isMetricFixedPerCollection() {
    return true;
  }

  private static final List<VectorMetadataField> METADATA =
      List.of(
          new VectorMetadataField("category", VectorFieldType.STRING, true),
          new VectorMetadataField("year", VectorFieldType.INTEGER, true),
          new VectorMetadataField("weight", VectorFieldType.NUMBER, false),
          new VectorMetadataField("published", VectorFieldType.BOOLEAN, false));

  private static Map<String, Object> metadata(
      String category, Long year, Double weight, Boolean published) {
    Map<String, Object> metadata = new LinkedHashMap<>();
    metadata.put("category", category);
    metadata.put("year", year);
    metadata.put("weight", weight);
    metadata.put("published", published);
    return metadata;
  }

  /** Three chunks of two documents, at cosine similarity 1, 0.6 and 0 of the query [1, 0, 0]. */
  private static List<VectorRecord> records() {
    return List.of(
        new VectorRecord(
            "doc1_0",
            "doc1",
            0,
            "first",
            new float[] {1f, 0f, 0f},
            metadata("a", 2024L, 1.5, true)),
        new VectorRecord(
            "doc1_1",
            "doc1",
            1,
            "second",
            new float[] {0.6f, 0.8f, 0f},
            metadata("b", 2025L, 2.5, false)),
        new VectorRecord(
            "doc2_0",
            "doc2",
            0,
            "third",
            new float[] {0f, 1f, 0f},
            metadata("a", 2025L, null, null)));
  }

  private static final float[] QUERY = {1f, 0f, 0f};

  private String createLoadedCollection(VectorDistanceMetric metric) throws HopException {
    String collection = newCollectionName(metric.name().toLowerCase());
    try (IVectorStoreConnection connection = connect()) {
      connection.ensureCollection(new VectorCollectionDefinition(collection, 3, metric, METADATA));
      assertTrue(connection.upsert(collection, records()).isEmpty());
    }
    return collection;
  }

  private List<VectorSearchHit> search(
      String collection, VectorDistanceMetric metric, List<VectorFilter> filters)
      throws HopException {
    try (IVectorStoreConnection connection = connect()) {
      return connection.search(
          new VectorSearchRequest(collection, QUERY, 10, metric, filters, METADATA));
    }
  }

  private static List<String> ids(List<VectorSearchHit> hits) {
    List<String> ids = new ArrayList<>();
    for (VectorSearchHit hit : hits) {
      ids.add(hit.id());
    }
    return ids;
  }

  private static void assertScores(List<VectorSearchHit> hits, double... scores) {
    assertEquals(scores.length, hits.size(), "number of hits");
    for (int i = 0; i < scores.length; i++) {
      assertEquals(scores[i], hits.get(i).score(), TOLERANCE, "score of hit " + i);
    }
  }

  @Test
  void testCosineSearchReturnsRecordsNearestFirst() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    List<VectorSearchHit> hits = search(collection, VectorDistanceMetric.COSINE, List.of());
    assertEquals(List.of("doc1_0", "doc1_1", "doc2_0"), ids(hits));
    assertScores(hits, 1.0, 0.6, 0.0);

    VectorSearchHit first = hits.get(0);
    assertEquals("doc1", first.documentId());
    assertEquals(0L, first.chunkIndex());
    assertEquals("first", first.content());
    assertEquals("a", first.metadata().get("category"));
    assertEquals(2024L, first.metadata().get("year"));
    assertEquals(1.5, (Double) first.metadata().get("weight"), TOLERANCE);
    assertEquals(Boolean.TRUE, first.metadata().get("published"));
    assertEquals(Boolean.FALSE, hits.get(1).metadata().get("published"));
    assertNull(hits.get(2).metadata().get("weight"));
  }

  @Test
  void testEuclideanScores() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.L2);
    List<VectorSearchHit> hits = search(collection, VectorDistanceMetric.L2, List.of());
    assertEquals(List.of("doc1_0", "doc1_1", "doc2_0"), ids(hits));
    assertScores(hits, 1.0, 1.0 / (1.0 + Math.sqrt(0.8)), 1.0 / (1.0 + Math.sqrt(2.0)));
  }

  @Test
  void testInnerProductScores() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.INNER_PRODUCT);
    List<VectorSearchHit> hits = search(collection, VectorDistanceMetric.INNER_PRODUCT, List.of());
    assertEquals(List.of("doc1_0", "doc1_1", "doc2_0"), ids(hits));
    assertScores(hits, 1.0, 0.6, 0.0);
  }

  @Test
  void testTopK() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    try (IVectorStoreConnection connection = connect()) {
      List<VectorSearchHit> hits =
          connection.search(
              new VectorSearchRequest(
                  collection, QUERY, 2, VectorDistanceMetric.COSINE, List.of(), List.of()));
      assertEquals(List.of("doc1_0", "doc1_1"), ids(hits));
    }
  }

  @Test
  void testFilters() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    VectorDistanceMetric cosine = VectorDistanceMetric.COSINE;
    assertEquals(
        List.of("doc2_0"),
        ids(
            search(
                collection,
                cosine,
                List.of(filter("document_id", VectorFieldType.STRING, "doc2")))));
    assertEquals(
        List.of("doc1_0", "doc2_0"),
        ids(
            search(
                collection, cosine, List.of(filter("chunk_index", VectorFieldType.INTEGER, 0L)))));
    assertEquals(
        List.of("doc1_0", "doc2_0"),
        ids(search(collection, cosine, List.of(filter("category", VectorFieldType.STRING, "a")))));
    assertEquals(
        List.of("doc1_1", "doc2_0"),
        ids(search(collection, cosine, List.of(filter("year", VectorFieldType.INTEGER, 2025L)))));
    assertEquals(
        List.of("doc1_1"),
        ids(search(collection, cosine, List.of(filter("weight", VectorFieldType.NUMBER, 2.5)))));
    assertEquals(
        List.of("doc1_0"),
        ids(
            search(
                collection, cosine, List.of(filter("published", VectorFieldType.BOOLEAN, true)))));
    // Every filter has to match.
    assertEquals(
        List.of("doc2_0"),
        ids(
            search(
                collection,
                cosine,
                List.of(
                    filter("category", VectorFieldType.STRING, "a"),
                    filter("year", VectorFieldType.INTEGER, 2025L)))));
    assertEquals(
        List.of(),
        ids(search(collection, cosine, List.of(filter("category", VectorFieldType.STRING, "z")))));
  }

  private static VectorFilter filter(String field, VectorFieldType type, Object value) {
    return new VectorFilter(field, type, value);
  }

  @Test
  void testUpsertReplacesRecordsWithTheSameId() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    try (IVectorStoreConnection connection = connect()) {
      assertTrue(
          connection
              .upsert(
                  collection,
                  List.of(
                      new VectorRecord(
                          "doc2_0",
                          "doc2",
                          0,
                          "third, new version",
                          new float[] {0f, 0f, 1f},
                          metadata("c", 2026L, 3.5, true))))
              .isEmpty());
    }
    List<VectorSearchHit> hits = search(collection, VectorDistanceMetric.COSINE, List.of());
    assertEquals(3, hits.size());
    VectorSearchHit replaced = hits.get(2);
    assertEquals("doc2_0", replaced.id());
    assertEquals("third, new version", replaced.content());
    assertEquals("c", replaced.metadata().get("category"));
  }

  @Test
  void testDeleteDocuments() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    try (IVectorStoreConnection connection = connect()) {
      connection.deleteDocuments(collection, List.of("doc1", "no-such-document"));
    }
    assertEquals(
        List.of("doc2_0"), ids(search(collection, VectorDistanceMetric.COSINE, List.of())));
  }

  @Test
  void testUuidRecordIdIsKept() throws Exception {
    String collection = newCollectionName("uuid");
    String uuid = "6f1d2c3b-4a59-4e87-9d10-2b3c4d5e6f70";
    try (IVectorStoreConnection connection = connect()) {
      connection.ensureCollection(
          new VectorCollectionDefinition(collection, 3, VectorDistanceMetric.COSINE, List.of()));
      connection.upsert(
          collection,
          List.of(new VectorRecord(uuid, null, 0, "text", new float[] {1f, 0f, 0f}, Map.of())));
      List<VectorSearchHit> hits =
          connection.search(
              new VectorSearchRequest(
                  collection, QUERY, 5, VectorDistanceMetric.COSINE, List.of(), List.of()));
      assertEquals(List.of(uuid), ids(hits));
      assertNull(hits.get(0).documentId());
      assertEquals(0L, hits.get(0).chunkIndex());
    }
  }

  @Test
  void testEnsureCollectionTwiceAndAddsMetadataFields() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    List<VectorMetadataField> more = new ArrayList<>(METADATA);
    more.add(new VectorMetadataField("source", VectorFieldType.STRING, true));
    try (IVectorStoreConnection connection = connect()) {
      connection.ensureCollection(
          new VectorCollectionDefinition(collection, 3, VectorDistanceMetric.COSINE, more));
      Map<String, Object> values = metadata("d", 2027L, 4.5, false);
      values.put("source", "web");
      connection.upsert(
          collection,
          List.of(
              new VectorRecord("doc3_0", "doc3", 0, "fourth", new float[] {1f, 0f, 0f}, values)));
      List<VectorSearchHit> hits =
          connection.search(
              new VectorSearchRequest(
                  collection,
                  QUERY,
                  10,
                  VectorDistanceMetric.COSINE,
                  List.of(filter("source", VectorFieldType.STRING, "web")),
                  more));
      assertEquals(List.of("doc3_0"), ids(hits));
      assertEquals("web", hits.get(0).metadata().get("source"));
    }
  }

  @Test
  void testEnsureCollectionWithOtherDimensionsFails() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    try (IVectorStoreConnection connection = connect()) {
      assertThrows(
          HopException.class,
          () ->
              connection.ensureCollection(
                  new VectorCollectionDefinition(
                      collection, 4, VectorDistanceMetric.COSINE, METADATA)));
    }
  }

  @Test
  void testOtherMetricFails() throws Exception {
    if (!isMetricFixedPerCollection()) {
      return;
    }
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    try (IVectorStoreConnection connection = connect()) {
      assertThrows(
          HopException.class,
          () ->
              connection.ensureCollection(
                  new VectorCollectionDefinition(
                      collection, 3, VectorDistanceMetric.L2, METADATA)));
      assertThrows(
          HopException.class,
          () ->
              connection.search(
                  new VectorSearchRequest(
                      collection, QUERY, 5, VectorDistanceMetric.L2, List.of(), List.of())));
    }
  }

  /** A record with a vector of the wrong size fails, alone or with the whole batch. */
  @Test
  void testRefusedRecord() throws Exception {
    String collection = createLoadedCollection(VectorDistanceMetric.COSINE);
    List<VectorRecord> batch =
        List.of(
            new VectorRecord("ok_0", "ok", 0, "fine", new float[] {1f, 0f, 0f}, Map.of()),
            new VectorRecord(
                "bad_0", "bad", 0, "too long", new float[] {1f, 0f, 0f, 0f}, Map.of()));
    try (IVectorStoreConnection connection = connect()) {
      Map<Integer, String> refused;
      try {
        refused = connection.upsert(collection, batch);
      } catch (HopException e) {
        // The batch failed as a whole: the transform then writes the records one by one.
        assertThrows(
            HopException.class, () -> connection.upsert(collection, List.of(batch.get(1))));
        assertTrue(connection.upsert(collection, List.of(batch.get(0))).isEmpty());
        return;
      }
      assertEquals(List.of(1), new ArrayList<>(refused.keySet()));
    }
  }

  /** No store creates a collection on its own: only ensureCollection does. */
  @Test
  void testMissingCollectionFails() throws Exception {
    String collection = newCollectionName("missing");
    try (IVectorStoreConnection connection = connect()) {
      assertThrows(
          HopException.class,
          () ->
              connection.upsert(
                  collection,
                  List.of(
                      new VectorRecord(
                          "x_0", "x", 0, "text", new float[] {1f, 0f, 0f}, Map.of()))));
      assertThrows(
          HopException.class,
          () ->
              connection.search(
                  new VectorSearchRequest(
                      collection, QUERY, 5, VectorDistanceMetric.COSINE, List.of(), List.of())));
    }
  }
}
