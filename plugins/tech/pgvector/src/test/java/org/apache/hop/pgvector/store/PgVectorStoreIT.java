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

package org.apache.hop.pgvector.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorMetadataField;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.core.vectorstore.VectorStoreConformance;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** The vector store conformance tests against PostgreSQL with pgvector. */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class PgVectorStoreIT extends VectorStoreConformance {
  private static final String CONNECTION = "pg";
  private static final AtomicInteger COUNTER = new AtomicInteger();
  private static final IVariables variables = new Variables();
  private static PostgreSQLContainer<?> container;
  private static MemoryMetadataProvider metadataProvider;
  private static PgVectorStore vectorStore;

  @BeforeAll
  static void setUp() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container =
        new PostgreSQLContainer<>(
            DockerImageName.parse("pgvector/pgvector:pg16").asCompatibleSubstituteFor("postgres"));
    container.start();
    metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta());
    vectorStore = new PgVectorStore();
    vectorStore.setConnection(CONNECTION);
  }

  @AfterAll
  static void tearDown() {
    if (container != null) {
      container.stop();
    }
  }

  private static DatabaseMeta databaseMeta() {
    return new DatabaseMeta(
        CONNECTION,
        "POSTGRESQL",
        "Native",
        container.getHost(),
        container.getDatabaseName(),
        Integer.toString(container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)),
        container.getUsername(),
        container.getPassword());
  }

  @Override
  protected IVectorStoreConnection connect() throws HopException {
    return vectorStore.connect(LogChannel.GENERAL, variables, metadataProvider, "pgvector");
  }

  @Override
  protected String newCollectionName(String prefix) {
    return "it_" + prefix + "_" + COUNTER.incrementAndGet();
  }

  /** The search picks the distance operator: a table has no metric of its own. */
  @Override
  protected boolean isMetricFixedPerCollection() {
    return false;
  }

  @Test
  void testConnection() throws Exception {
    assertTrue(vectorStore.test(variables, metadataProvider, "pgvector").startsWith(CONNECTION));
  }

  /**
   * A table written by the pgvector upsert transform, with TEXT mapped columns, can be searched.
   */
  @Test
  void testSearchesATableOfThePgVectorUpsertTransform() throws Exception {
    try (Database database = new Database(new LoggingObject("setup"), variables, databaseMeta())) {
      database.connect();
      database.execStatement(
          "CREATE TABLE legacy_chunks (id TEXT PRIMARY KEY, document_id TEXT, chunk_index INTEGER,"
              + " content TEXT NOT NULL, embedding vector(3), category TEXT, published TEXT)");
      // The pgvector upsert transform writes a Boolean as Y or N.
      database.execStatement(
          "INSERT INTO legacy_chunks VALUES ('d_0', 'd', 0, 'text', '[1,0,0]', 'a', 'Y')");
    }
    VectorMetadataField published =
        new VectorMetadataField("published", VectorFieldType.BOOLEAN, false);
    try (IVectorStoreConnection connection = connect()) {
      connection.ensureCollection(
          new VectorCollectionDefinition(
              "legacy_chunks", 3, VectorDistanceMetric.COSINE, List.of(published)));
      connection.upsert(
          "legacy_chunks",
          List.of(
              new VectorRecord(
                  "d_1", "d", 1, "more", new float[] {0f, 1f, 0f}, Map.of("published", false))));
      List<VectorSearchHit> hits =
          connection.search(
              new VectorSearchRequest(
                  "legacy_chunks",
                  new float[] {1f, 0f, 0f},
                  5,
                  VectorDistanceMetric.COSINE,
                  List.of(),
                  List.of()));
      assertEquals(2, hits.size());
      assertEquals("d_0", hits.get(0).id());

      List<VectorSearchHit> publishedHits =
          connection.search(
              new VectorSearchRequest(
                  "legacy_chunks",
                  new float[] {1f, 0f, 0f},
                  5,
                  VectorDistanceMetric.COSINE,
                  List.of(new VectorFilter("published", VectorFieldType.BOOLEAN, true)),
                  List.of(published)));
      assertEquals(List.of("d_0"), publishedHits.stream().map(VectorSearchHit::id).toList());
      assertEquals(true, publishedHits.get(0).metadata().get("published"));
    }
    try (Database database = new Database(new LoggingObject("check"), variables, databaseMeta())) {
      database.connect();
      assertEquals(
          "N",
          database
              .getOneRow("SELECT published FROM legacy_chunks WHERE id = 'd_1'")
              .getString(0, null));
    }
  }
}
