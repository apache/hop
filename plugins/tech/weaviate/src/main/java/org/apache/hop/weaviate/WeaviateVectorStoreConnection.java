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

package org.apache.hop.weaviate;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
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
 * A connection to Weaviate. A collection is a Weaviate collection (class) without a vectorizer: the
 * vectors come from Hop. Weaviate starts class names with a capital, so collection {@code
 * hop_rag_chunks} is class {@code Hop_rag_chunks}. An object's ID is {@link
 * VectorRecordIds#toUuid(String)} of the record ID, which is kept in property {@link
 * VectorStoreFields#RECORD_ID}.
 */
public class WeaviateVectorStoreConnection implements IVectorStoreConnection {
  private static final Pattern CLASS_NAME = Pattern.compile("[A-Z][_0-9A-Za-z]*");

  private final VectorStoreHttpClient client;
  private final ILogChannel log;

  /** The distance metric of every collection used so far: also the collections known to exist. */
  private final Map<String, VectorDistanceMetric> metrics = new HashMap<>();

  /**
   * Per collection, the text properties that are not compared as a whole (tokenization other than
   * field), for example in a collection created outside Hop.
   */
  private final Map<String, Set<String>> tokenizedProperties = new HashMap<>();

  public WeaviateVectorStoreConnection(VectorStoreHttpClient client, ILogChannel log) {
    this.client = client;
    this.log = log;
  }

  /** The Weaviate class of a collection: its name with a capital first letter. */
  static String className(String collection) throws HopException {
    String name =
        collection == null || collection.isEmpty()
            ? ""
            : Character.toUpperCase(collection.charAt(0)) + collection.substring(1);
    if (!CLASS_NAME.matcher(name).matches()) {
      throw new HopException(
          "'"
              + collection
              + "' is not a valid Weaviate collection name: use letters, digits and underscores,"
              + " starting with a letter");
    }
    return name;
  }

  @Override
  public void ensureCollection(VectorCollectionDefinition definition) throws HopException {
    String className = className(definition.name());
    JsonNode schema = readSchema(className);
    if (schema == null) {
      List<Map<String, Object>> properties = new ArrayList<>();
      properties.add(property(VectorStoreFields.RECORD_ID, VectorFieldType.STRING, true));
      properties.add(property(VectorStoreFields.DOCUMENT_ID, VectorFieldType.STRING, true));
      properties.add(property(VectorStoreFields.CHUNK_INDEX, VectorFieldType.INTEGER, false));
      properties.add(property(VectorStoreFields.CONTENT, VectorFieldType.STRING, false));
      for (VectorMetadataField field : definition.metadataFields()) {
        properties.add(property(field.name(), field.type(), true));
      }
      Map<String, Object> classDefinition = new LinkedHashMap<>();
      classDefinition.put("class", className);
      classDefinition.put("vectorizer", "none");
      classDefinition.put("vectorIndexConfig", Map.of("distance", distanceOf(definition.metric())));
      classDefinition.put("properties", properties);
      VectorStoreHttpClient.Response created = client.send("POST", "/v1/schema", classDefinition);
      // 422: another copy or run created it in the meantime, or the definition was refused.
      if (created.status() != 422) {
        check(created, "create collection " + className);
        if (log != null) {
          log.logBasic("Created Weaviate collection " + className);
        }
      }
      schema = readSchema(className);
      if (schema == null) {
        throw new HopException(
            "Weaviate collection "
                + className
                + " was not created"
                + (created.body() == null ? "" : ": " + created.body()));
      }
    }

    VectorDistanceMetric metric = remember(className, schema);
    if (metric != definition.metric()) {
      throw new HopException(
          "Weaviate collection "
              + className
              + " compares vectors with "
              + metric
              + " instead of "
              + definition.metric());
    }

    // Metadata fields added to the mapping later become new properties.
    Map<String, String> existing = new HashMap<>();
    for (JsonNode property : schema.path("properties")) {
      existing.put(property.path("name").asText(), property.path("dataType").path(0).asText());
    }
    for (VectorMetadataField field : definition.metadataFields()) {
      String dataType = existing.get(field.name());
      if (dataType == null) {
        check(
            client.send(
                "POST",
                "/v1/schema/" + className + "/properties",
                property(field.name(), field.type(), true)),
            "add property " + field.name() + " to collection " + className);
      } else if (!dataType.equals(dataTypeOf(field.type()))) {
        throw new HopException(
            "Property "
                + field.name()
                + " of Weaviate collection "
                + className
                + " has type "
                + dataType
                + ", not "
                + dataTypeOf(field.type()));
      }
    }

    checkDimensions(className, definition.dimensions());
  }

  /**
   * Weaviate takes the number of dimensions from the first vector, so it can only be compared with
   * a stored one.
   */
  private void checkDimensions(String className, int dimensions) throws HopException {
    JsonNode objects =
        check(
            client.send("GET", "/v1/objects?class=" + className + "&limit=1&include=vector", null),
            "read an object of collection " + className);
    JsonNode vector = objects.path("objects").path(0).path("vector");
    if (vector.isArray() && vector.size() != dimensions) {
      throw new HopException(
          "Weaviate collection "
              + className
              + " has vectors of "
              + vector.size()
              + " dimensions instead of "
              + dimensions);
    }
  }

  /**
   * The metric of an existing collection. Fails when it does not exist: otherwise Weaviate's
   * automatic schema would create it on the first write, unlike the other vector stores.
   */
  private VectorDistanceMetric existingCollection(String className) throws HopException {
    VectorDistanceMetric metric = metrics.get(className);
    if (metric == null) {
      JsonNode schema = readSchema(className);
      if (schema == null) {
        throw new HopException("Weaviate collection " + className + " does not exist");
      }
      metric = remember(className, schema);
    }
    return metric;
  }

  /** Keeps the metric and the tokenized text properties of a collection, returns the metric. */
  private VectorDistanceMetric remember(String className, JsonNode schema) throws HopException {
    VectorDistanceMetric metric = metricOf(className, schema);
    Set<String> tokenized = new HashSet<>();
    for (JsonNode property : schema.path("properties")) {
      String dataType = property.path("dataType").path(0).asText();
      if (dataType.startsWith("text") && !"field".equals(property.path("tokenization").asText())) {
        tokenized.add(property.path("name").asText());
      }
    }
    metrics.put(className, metric);
    tokenizedProperties.put(className, tokenized);
    return metric;
  }

  /**
   * Weaviate matches a text property with another tokenization than field word by word: {@code
   * doc-1} would also match {@code doc-2}. Deletes and filters need the whole value.
   */
  private void checkWholeValues(String className, String property) throws HopException {
    if (tokenizedProperties.getOrDefault(className, Set.of()).contains(property)) {
      throw new HopException(
          "Property "
              + property
              + " of Weaviate collection "
              + className
              + " is not compared as a whole value (tokenization field): Hop can't delete or"
              + " filter on it");
    }
  }

  @Override
  public Map<Integer, String> upsert(String collection, List<VectorRecord> records)
      throws HopException {
    String className = className(collection);
    existingCollection(className);
    List<Map<String, Object>> objects = new ArrayList<>(records.size());
    for (VectorRecord vectorRecord : records) {
      Map<String, Object> properties = new LinkedHashMap<>();
      properties.put(VectorStoreFields.RECORD_ID, vectorRecord.id());
      properties.put(VectorStoreFields.DOCUMENT_ID, vectorRecord.documentId());
      properties.put(VectorStoreFields.CHUNK_INDEX, vectorRecord.chunkIndex());
      properties.put(VectorStoreFields.CONTENT, vectorRecord.content());
      properties.putAll(vectorRecord.metadata());
      Map<String, Object> object = new LinkedHashMap<>();
      object.put("class", className);
      object.put("id", VectorRecordIds.toUuid(vectorRecord.id()).toString());
      object.put("vector", vectorRecord.vector());
      object.put("properties", properties);
      objects.add(object);
    }
    JsonNode results =
        check(
            client.send("POST", "/v1/batch/objects", Map.of("objects", objects)),
            "write " + records.size() + " objects to collection " + className);
    // Weaviate writes every object on its own and answers with a result per object, in order.
    Map<Integer, String> refused = new LinkedHashMap<>();
    for (int i = 0; i < results.size() && i < records.size(); i++) {
      JsonNode errors = results.path(i).path("result").path("errors").path("error");
      if (errors.isArray() && !errors.isEmpty()) {
        List<String> messages = new ArrayList<>();
        for (JsonNode error : errors) {
          messages.add(error.path("message").asText());
        }
        refused.put(i, String.join("; ", messages));
      }
    }
    return refused;
  }

  @Override
  public void deleteDocuments(String collection, List<String> documentIds) throws HopException {
    if (documentIds.isEmpty()) {
      return;
    }
    String className = className(collection);
    existingCollection(className);
    checkWholeValues(className, VectorStoreFields.DOCUMENT_ID);
    Map<String, Object> where = new LinkedHashMap<>();
    where.put("path", List.of(VectorStoreFields.DOCUMENT_ID));
    where.put("operator", "ContainsAny");
    where.put("valueTextArray", documentIds);
    Map<String, Object> body =
        Map.of("match", Map.of("class", className, "where", where), "output", "minimal");
    // A delete removes at most a limit of objects at a time (QUERY_MAXIMUM_RESULTS).
    for (int round = 0; round < 10_000; round++) {
      JsonNode results =
          check(
                  client.send("DELETE", "/v1/batch/objects", body),
                  "delete documents from collection " + className)
              .path("results");
      if (results.path("failed").asLong() > 0) {
        throw new HopException(
            "Weaviate failed to delete "
                + results.path("failed").asLong()
                + " objects from collection "
                + className);
      }
      long successful = results.path("successful").asLong();
      long limit = results.path("limit").asLong();
      if (successful == 0 || successful < limit) {
        return;
      }
    }
    throw new HopException("Unable to delete all the objects of the documents from " + className);
  }

  @Override
  public List<VectorSearchHit> search(VectorSearchRequest request) throws HopException {
    String className = className(request.collection());
    VectorDistanceMetric metric = existingCollection(className);
    if (metric != request.metric()) {
      throw new HopException(
          "Weaviate collection "
              + className
              + " compares vectors with "
              + metric
              + ", not with "
              + request.metric());
    }
    for (VectorFilter filter : request.filters()) {
      checkWholeValues(className, filter.field());
    }

    String query = graphQlQuery(className, request);
    JsonNode response =
        check(
            client.send("POST", "/v1/graphql", Map.of("query", query)),
            "search collection " + className);
    JsonNode errors = response.path("errors");
    if (errors.isArray() && !errors.isEmpty()) {
      List<String> messages = new ArrayList<>();
      for (JsonNode error : errors) {
        messages.add(error.path("message").asText());
      }
      throw new HopException(
          "Unable to search Weaviate collection " + className + ": " + String.join("; ", messages));
    }

    List<VectorSearchHit> hits = new ArrayList<>();
    for (JsonNode object : response.path("data").path("Get").path(className)) {
      JsonNode additional = object.path("_additional");
      double distance = additional.path("distance").asDouble();
      double score =
          switch (metric) {
            case L2 -> VectorDistanceMetric.scoreOfSquaredEuclideanDistance(distance);
            case INNER_PRODUCT -> VectorDistanceMetric.scoreOfNegativeInnerProduct(distance);
            default -> VectorDistanceMetric.scoreOfCosineDistance(distance);
          };
      Map<String, Object> metadata = new LinkedHashMap<>();
      for (VectorMetadataField field : request.returnFields()) {
        metadata.put(field.name(), field.type().fromStoredValue(valueOf(object.get(field.name()))));
      }
      String id = textOf(object.get(VectorStoreFields.RECORD_ID));
      JsonNode chunkIndex = object.get(VectorStoreFields.CHUNK_INDEX);
      hits.add(
          new VectorSearchHit(
              id != null ? id : additional.path("id").asText(),
              textOf(object.get(VectorStoreFields.DOCUMENT_ID)),
              chunkIndex != null && chunkIndex.isNumber() ? chunkIndex.longValue() : null,
              textOf(object.get(VectorStoreFields.CONTENT)),
              score,
              metadata));
    }
    return hits;
  }

  /** A near-vector GraphQL query. Field names are checked, values are written as JSON literals. */
  static String graphQlQuery(String className, VectorSearchRequest request) throws HopException {
    StringBuilder query = new StringBuilder("{ Get { ");
    query.append(className).append("(nearVector: {vector: ");
    query.append(json(request.vector()));
    query.append("}, limit: ").append(request.topK());
    if (!request.filters().isEmpty()) {
      query.append(", where: ");
      if (request.filters().size() == 1) {
        query.append(whereOf(request.filters().get(0)));
      } else {
        query.append("{operator: And, operands: [");
        for (int i = 0; i < request.filters().size(); i++) {
          query.append(i > 0 ? ", " : "").append(whereOf(request.filters().get(i)));
        }
        query.append("]}");
      }
    }
    query.append(") { ");
    query.append(VectorStoreFields.RECORD_ID).append(' ');
    query.append(VectorStoreFields.DOCUMENT_ID).append(' ');
    query.append(VectorStoreFields.CHUNK_INDEX).append(' ');
    query.append(VectorStoreFields.CONTENT).append(' ');
    for (VectorMetadataField field : request.returnFields()) {
      query.append(checkedName(field.name())).append(' ');
    }
    query.append("_additional { id distance } } } }");
    return query.toString();
  }

  private static String whereOf(VectorFilter filter) throws HopException {
    String valueKey =
        switch (filter.type()) {
          case INTEGER -> "valueInt";
          case NUMBER -> "valueNumber";
          case BOOLEAN -> "valueBoolean";
          default -> "valueText";
        };
    return "{path: [\""
        + checkedName(filter.field())
        + "\"], operator: Equal, "
        + valueKey
        + ": "
        + json(filter.value())
        + "}";
  }

  private static String checkedName(String name) throws HopException {
    if (!VectorStoreFields.isValidName(name)) {
      throw new HopException("'" + name + "' is not a valid field name");
    }
    return name;
  }

  private static String json(Object value) throws HopException {
    try {
      return VectorStoreHttpClient.getMapper().writeValueAsString(value);
    } catch (JsonProcessingException e) {
      throw new HopException("Unable to write " + value + " as JSON", e);
    }
  }

  @Override
  public void close() {
    client.close();
  }

  /** The schema of a class, or null when it does not exist. */
  private JsonNode readSchema(String className) throws HopException {
    VectorStoreHttpClient.Response response = client.send("GET", "/v1/schema/" + className, null);
    if (response.status() == 404) {
      return null;
    }
    return check(response, "read collection " + className);
  }

  static Map<String, Object> property(String name, VectorFieldType type, boolean filterOnly) {
    Map<String, Object> property = new LinkedHashMap<>();
    property.put("name", name);
    property.put("dataType", List.of(dataTypeOf(type)));
    if (type == VectorFieldType.STRING && filterOnly) {
      // IDs and metadata are compared as a whole, not word by word.
      property.put("tokenization", "field");
    }
    return property;
  }

  static String dataTypeOf(VectorFieldType type) {
    return switch (type) {
      case INTEGER -> "int";
      case NUMBER -> "number";
      case BOOLEAN -> "boolean";
      default -> "text";
    };
  }

  static String distanceOf(VectorDistanceMetric metric) {
    return switch (metric) {
      case L2 -> "l2-squared";
      case INNER_PRODUCT -> "dot";
      default -> "cosine";
    };
  }

  private static VectorDistanceMetric metricOf(String className, JsonNode schema)
      throws HopException {
    if (schema.path("vectorConfig").size() > 0) {
      throw new HopException(
          "Weaviate collection "
              + className
              + " uses named vectors, which are not supported: use a collection with a single"
              + " vector");
    }
    String distance = schema.path("vectorIndexConfig").path("distance").asText("cosine");
    return switch (distance) {
      case "cosine" -> VectorDistanceMetric.COSINE;
      case "l2-squared" -> VectorDistanceMetric.L2;
      case "dot" -> VectorDistanceMetric.INNER_PRODUCT;
      default ->
          throw new HopException(
              "Weaviate collection "
                  + className
                  + " uses distance "
                  + distance
                  + ", which Hop doesn't support");
    };
  }

  /** The body of a successful response, or an exception with Weaviate's error. */
  static JsonNode check(VectorStoreHttpClient.Response response, String what) throws HopException {
    if (response.isSuccessful()) {
      return response.body();
    }
    String error = "";
    JsonNode body = response.body();
    if (body != null) {
      List<String> messages = new ArrayList<>();
      for (JsonNode message : body.path("error")) {
        messages.add(message.path("message").asText());
      }
      error =
          messages.isEmpty()
              ? body.path("message").asText(body.toString())
              : String.join("; ", messages);
    }
    throw new HopException(
        "Unable to " + what + " in Weaviate (HTTP " + response.status() + "): " + error);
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
}
