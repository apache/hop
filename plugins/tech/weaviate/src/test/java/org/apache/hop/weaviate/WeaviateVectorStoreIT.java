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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.core.vectorstore.VectorStoreConformance;
import org.apache.hop.core.vectorstore.VectorStoreHttpClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/** The vector store conformance tests against a real Weaviate server. */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class WeaviateVectorStoreIT extends VectorStoreConformance {
  private static final AtomicInteger COUNTER = new AtomicInteger();
  private static final IVariables variables = Variables.getADefaultVariableSpace();
  private static GenericContainer<?> weaviate;
  private static WeaviateVectorStore vectorStore;

  @BeforeAll
  static void setUp() throws Exception {
    HopClientEnvironment.init();
    assumeTrue(
        DockerClientFactory.instance().isDockerAvailable(),
        "Docker is required for WeaviateVectorStoreIT");
    weaviate =
        new GenericContainer<>(DockerImageName.parse("semitechnologies/weaviate:1.40.8"))
            .withExposedPorts(8080)
            .withEnv("AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED", "true")
            .withEnv("PERSISTENCE_DATA_PATH", "/var/lib/weaviate")
            .withEnv("DEFAULT_VECTORIZER_MODULE", "none")
            .withEnv("CLUSTER_HOSTNAME", "node1")
            .waitingFor(Wait.forHttp("/v1/.well-known/ready").forPort(8080))
            .withStartupTimeout(Duration.ofMinutes(3));
    try {
      weaviate.start();
    } catch (Exception e) {
      abort("Weaviate container did not become ready: " + e.getMessage());
    }
    vectorStore = new WeaviateVectorStore();
    vectorStore.setHostname(weaviate.getHost());
    vectorStore.setPort(Integer.toString(weaviate.getMappedPort(8080)));
  }

  @AfterAll
  static void tearDown() {
    if (weaviate != null) {
      weaviate.stop();
    }
  }

  @Override
  protected IVectorStoreConnection connect() throws HopException {
    return vectorStore.connect(LogChannel.GENERAL, variables, null, "weaviate");
  }

  @Override
  protected String newCollectionName(String prefix) {
    return "it_" + prefix + "_" + COUNTER.incrementAndGet();
  }

  @Test
  void testConnection() throws Exception {
    assertTrue(vectorStore.test(variables, null, "weaviate").startsWith("http://"));
  }

  private static void createClass(Map<String, Object> definition) throws HopException {
    try (VectorStoreHttpClient client =
        new VectorStoreHttpClient(
            vectorStore.getUrl(variables), Map.of(), Duration.ofSeconds(30))) {
      assertTrue(client.send("POST", "/v1/schema", definition).isSuccessful());
    }
  }

  /**
   * A collection created outside Hop with word tokenization would match doc-1 with doc-2: delete
   * and filters refuse it.
   */
  @Test
  void testWordTokenizedDocumentIdIsRefused() throws Exception {
    String collection = newCollectionName("word");
    createClass(
        Map.of(
            "class",
            WeaviateVectorStoreConnection.className(collection),
            "vectorizer",
            "none",
            "properties",
            List.of(
                Map.of("name", "document_id", "dataType", List.of("text")),
                Map.of("name", "category", "dataType", List.of("text")))));
    try (IVectorStoreConnection connection = connect()) {
      HopException delete =
          assertThrows(
              HopException.class, () -> connection.deleteDocuments(collection, List.of("doc-1")));
      assertTrue(delete.getMessage().contains("document_id"), delete.getMessage());
      assertThrows(
          HopException.class,
          () ->
              connection.search(
                  new VectorSearchRequest(
                      collection,
                      new float[] {1f, 0f, 0f},
                      5,
                      VectorDistanceMetric.COSINE,
                      List.of(new VectorFilter("category", VectorFieldType.STRING, "a")),
                      List.of())));
    }
  }

  /** Named vectors each have their own metric: refused instead of assuming cosine. */
  @Test
  void testNamedVectorsAreRefused() throws Exception {
    String collection = newCollectionName("named");
    createClass(
        Map.of(
            "class",
            WeaviateVectorStoreConnection.className(collection),
            "vectorConfig",
            Map.of(
                "default",
                Map.of(
                    "vectorizer",
                    Map.of("none", Map.of()),
                    "vectorIndexType",
                    "hnsw",
                    "vectorIndexConfig",
                    Map.of("distance", "dot")))));
    try (IVectorStoreConnection connection = connect()) {
      HopException e =
          assertThrows(
              HopException.class,
              () ->
                  connection.search(
                      new VectorSearchRequest(
                          collection,
                          new float[] {1f, 0f, 0f},
                          5,
                          VectorDistanceMetric.COSINE,
                          List.of(),
                          List.of())));
      assertTrue(e.getMessage().contains("named vectors"), e.getMessage());
    }
  }
}
