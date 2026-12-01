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

package org.apache.hop.qdrant;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorMetadataField;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.core.vectorstore.VectorRecordIds;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.core.vectorstore.VectorStoreFields;
import org.apache.hop.core.vectorstore.VectorStoreHttpClient;

/**
 * A connection to Qdrant over REST. A record is a point: its ID is {@link
 * VectorRecordIds#toUuid(String)} of the record ID, which Qdrant needs to be a UUID or a number.
 * The record ID, document ID, chunk index, content and metadata fields are the payload.
 */
public class QdrantVectorStoreConnection implements IVectorStoreConnection {
  private final VectorStoreHttpClient client;
  private final ILogChannel log;

  /** The distance metric of every collection used so far. */
  private final Map<String, VectorDistanceMetric> metrics = new HashMap<>();

  public QdrantVectorStoreConnection(VectorStoreHttpClient client, ILogChannel log) {
    this.client = client;
    this.log = log;
  }

  @Override
  public void ensureCollection(VectorCollectionDefinition definition) throws HopException {
    String path = collectionPath(definition.name());
    JsonNode exists =
        check(client.send("GET", path + "/exists", null), "check collection " + definition.name());
    if (!exists.path("result").path("exists").asBoolean()) {
      Map<String, Object> vectors = new LinkedHashMap<>();
      vectors.put("size", definition.dimensions());
      vectors.put("distance", distanceOf(definition.metric()));
      VectorStoreHttpClient.Response created = client.send("PUT", path, Map.of("vectors", vectors));
      // 409: another copy or run created it in the meantime.
      if (created.status() != 409) {
        check(created, "create collection " + definition.name());
        if (log != null) {
          log.logBasic("Created Qdrant collection " + definition.name());
        }
      }
    }

    JsonNode result = collectionInfo(definition.name());
    JsonNode vectors = result.path("config").path("params").path("vectors");
    if (!vectors.has("size")) {
      throw new HopException(
          "Qdrant collection "
              + definition.name()
              + " has named vectors, only collections with a single unnamed vector are supported");
    }
    if (vectors.path("size").asInt() != definition.dimensions()) {
      throw new HopException(
          "Qdrant collection "
              + definition.name()
              + " has vectors of "
              + vectors.path("size").asInt()
              + " dimensions instead of "
              + definition.dimensions());
    }
    VectorDistanceMetric metric = metricOf(definition.name(), vectors.path("distance").asText());
    if (metric != definition.metric()) {
      throw new HopException(
          "Qdrant collection "
              + definition.name()
              + " compares vectors with "
              + metric
              + " instead of "
              + definition.metric());
    }
    metrics.put(definition.name(), metric);

    // Payload indexes: the document ID for deletes and filters, the metadata fields that ask for
    // one. Only missing ones: creating an index again with another type replaces it.
    JsonNode payloadSchema = result.path("payload_schema");
    Map<String, String> indexes = new LinkedHashMap<>();
    indexes.put(VectorStoreFields.DOCUMENT_ID, "keyword");
    for (VectorMetadataField field : definition.metadataFields()) {
      if (field.indexed()) {
        indexes.put(field.name(), indexTypeOf(field.type()));
      }
    }
    for (Map.Entry<String, String> index : indexes.entrySet()) {
      if (!payloadSchema.has(index.getKey())) {
        check(
            client.send(
                "PUT",
                path + "/index?wait=true",
                Map.of("field_name", index.getKey(), "field_schema", index.getValue())),
            "index field " + index.getKey() + " of collection " + definition.name());
      }
    }
  }

  @Override
  public Map<Integer, String> upsert(String collection, List<VectorRecord> records)
      throws HopException {
    List<Map<String, Object>> points = new ArrayList<>(records.size());
    for (VectorRecord vectorRecord : records) {
      Map<String, Object> payload = new LinkedHashMap<>();
      payload.put(VectorStoreFields.RECORD_ID, vectorRecord.id());
      payload.put(VectorStoreFields.DOCUMENT_ID, vectorRecord.documentId());
      payload.put(VectorStoreFields.CHUNK_INDEX, vectorRecord.chunkIndex());
      payload.put(VectorStoreFields.CONTENT, vectorRecord.content());
      payload.putAll(vectorRecord.metadata());
      Map<String, Object> point = new LinkedHashMap<>();
      point.put("id", VectorRecordIds.toUuid(vectorRecord.id()).toString());
      point.put("vector", vectorRecord.vector());
      point.put("payload", payload);
      points.add(point);
    }
    // Qdrant writes a batch completely or not at all.
    check(
        client.send(
            "PUT", collectionPath(collection) + "/points?wait=true", Map.of("points", points)),
        "write " + records.size() + " points to collection " + collection);
    return Map.of();
  }

  @Override
  public void deleteDocuments(String collection, List<String> documentIds) throws HopException {
    if (documentIds.isEmpty()) {
      return;
    }
    Map<String, Object> condition =
        Map.of("key", VectorStoreFields.DOCUMENT_ID, "match", Map.of("any", documentIds));
    check(
        client.send(
            "POST",
            collectionPath(collection) + "/points/delete?wait=true",
            Map.of("filter", Map.of("must", List.of(condition)))),
        "delete documents from collection " + collection);
  }

  @Override
  public List<VectorSearchHit> search(VectorSearchRequest request) throws HopException {
    VectorDistanceMetric metric = metric(request.collection());
    if (metric != request.metric()) {
      throw new HopException(
          "Qdrant collection "
              + request.collection()
              + " compares vectors with "
              + metric
              + ", not with "
              + request.metric());
    }
    List<String> payloadFields = new ArrayList<>();
    payloadFields.add(VectorStoreFields.RECORD_ID);
    payloadFields.add(VectorStoreFields.DOCUMENT_ID);
    payloadFields.add(VectorStoreFields.CHUNK_INDEX);
    payloadFields.add(VectorStoreFields.CONTENT);
    for (VectorMetadataField field : request.returnFields()) {
      payloadFields.add(field.name());
    }
    Map<String, Object> query = new LinkedHashMap<>();
    query.put("query", request.vector());
    query.put("limit", request.topK());
    query.put("with_payload", payloadFields);
    if (!request.filters().isEmpty()) {
      List<Object> must = new ArrayList<>();
      for (VectorFilter filter : request.filters()) {
        must.add(conditionOf(filter));
      }
      query.put("filter", Map.of("must", must));
    }
    JsonNode response =
        check(
            client.send("POST", collectionPath(request.collection()) + "/points/query", query),
            "search collection " + request.collection());

    List<VectorSearchHit> hits = new ArrayList<>();
    for (JsonNode point : response.path("result").path("points")) {
      JsonNode payload = point.path("payload");
      double score = point.path("score").asDouble();
      // Qdrant returns the similarity for cosine and dot, but the distance for Euclid.
      if (metric == VectorDistanceMetric.L2) {
        score = VectorDistanceMetric.scoreOfEuclideanDistance(score);
      }
      Map<String, Object> metadata = new LinkedHashMap<>();
      for (VectorMetadataField field : request.returnFields()) {
        metadata.put(
            field.name(), field.type().fromStoredValue(valueOf(payload.get(field.name()))));
      }
      String id = textOf(payload.get(VectorStoreFields.RECORD_ID));
      hits.add(
          new VectorSearchHit(
              id != null ? id : point.path("id").asText(),
              textOf(payload.get(VectorStoreFields.DOCUMENT_ID)),
              longOf(payload.get(VectorStoreFields.CHUNK_INDEX)),
              textOf(payload.get(VectorStoreFields.CONTENT)),
              score,
              metadata));
    }
    return hits;
  }

  @Override
  public void close() {
    client.close();
  }

  /**
   * The condition of a filter: a match on text, a whole number or a boolean, a range on a number.
   */
  static Map<String, Object> conditionOf(VectorFilter filter) {
    if (filter.type() == VectorFieldType.NUMBER) {
      // Qdrant matches text, whole numbers and booleans, but compares other numbers with a range.
      return Map.of(
          "key", filter.field(), "range", Map.of("gte", filter.value(), "lte", filter.value()));
    }
    return Map.of("key", filter.field(), "match", Map.of("value", filter.value()));
  }

  static String distanceOf(VectorDistanceMetric metric) {
    return switch (metric) {
      case L2 -> "Euclid";
      case INNER_PRODUCT -> "Dot";
      default -> "Cosine";
    };
  }

  static String indexTypeOf(VectorFieldType type) {
    return switch (type) {
      case INTEGER -> "integer";
      case NUMBER -> "float";
      case BOOLEAN -> "bool";
      default -> "keyword";
    };
  }

  private static VectorDistanceMetric metricOf(String collection, String distance)
      throws HopException {
    return switch (distance) {
      case "Cosine" -> VectorDistanceMetric.COSINE;
      case "Euclid" -> VectorDistanceMetric.L2;
      case "Dot" -> VectorDistanceMetric.INNER_PRODUCT;
      default ->
          throw new HopException(
              "Qdrant collection "
                  + collection
                  + " uses distance "
                  + distance
                  + ", which Hop doesn't support");
    };
  }

  private VectorDistanceMetric metric(String collection) throws HopException {
    VectorDistanceMetric metric = metrics.get(collection);
    if (metric == null) {
      JsonNode vectors = collectionInfo(collection).path("config").path("params").path("vectors");
      if (!vectors.has("distance")) {
        throw new HopException(
            "Qdrant collection "
                + collection
                + " has named vectors, only collections with a single unnamed vector are supported");
      }
      metric = metricOf(collection, vectors.path("distance").asText());
      metrics.put(collection, metric);
    }
    return metric;
  }

  private JsonNode collectionInfo(String collection) throws HopException {
    return check(
            client.send("GET", collectionPath(collection), null), "read collection " + collection)
        .path("result");
  }

  private static String collectionPath(String collection) {
    return "/collections/" + VectorStoreHttpClient.encode(collection);
  }

  /** The body of a successful response, or an exception with Qdrant's error. */
  static JsonNode check(VectorStoreHttpClient.Response response, String what) throws HopException {
    if (response.isSuccessful()) {
      return response.body();
    }
    String error =
        response.body() == null ? "" : response.body().path("status").path("error").asText("");
    throw new HopException(
        "Unable to " + what + " in Qdrant (HTTP " + response.status() + "): " + error);
  }

  private static Object valueOf(JsonNode node) {
    if (node == null || node.isNull() || node.isMissingNode()) {
      return null;
    }
    if (node.isBoolean()) {
      return node.booleanValue();
    }
    if (node.isIntegralNumber()) {
      return node.longValue();
    }
    if (node.isNumber()) {
      return node.doubleValue();
    }
    return node.isValueNode() ? node.asText() : node.toString();
  }

  private static String textOf(JsonNode node) {
    Object value = valueOf(node);
    return value == null ? null : value.toString();
  }

  private static Long longOf(JsonNode node) {
    return node == null || !node.isNumber() ? null : node.longValue();
  }
}
