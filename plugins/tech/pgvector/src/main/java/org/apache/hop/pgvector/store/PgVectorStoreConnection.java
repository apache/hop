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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorMetadataField;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.core.vectorstore.VectorStoreFields;
import org.apache.hop.pgvector.util.EmbeddingJsonParser;
import org.apache.hop.pgvector.util.PgVectorColumnType;
import org.apache.hop.pgvector.util.PgVectorSqlBuilder;
import org.apache.hop.pgvector.util.PgVectorTableColumn;
import org.apache.hop.pgvector.util.VectorDistanceMetric;

/**
 * A pgvector table as a vector store collection: columns id, document_id, chunk_index, content and
 * embedding, and a TEXT column per metadata field, as the pgvector upsert transform writes them.
 * Metadata values are stored as their text and converted back when they are read.
 */
public class PgVectorStoreConnection implements IVectorStoreConnection {
  private final Database database;
  private final String schemaName;
  private final boolean createHnswIndex;
  private final ILogChannel log;

  public PgVectorStoreConnection(
      Database database, String schemaName, boolean createHnswIndex, ILogChannel log) {
    this.database = database;
    this.schemaName = schemaName;
    this.createHnswIndex = createHnswIndex;
    this.log = log;
  }

  /** The database and schema, for the test of the connection. */
  String describe() {
    return database.getDatabaseMeta().getName() + ", schema " + schemaName;
  }

  private String table(String collection) {
    return PgVectorSqlBuilder.qualifiedTable(schemaName, collection);
  }

  @Override
  public void ensureCollection(VectorCollectionDefinition definition) throws HopException {
    String table = table(definition.name());
    List<PgVectorTableColumn> columns = new ArrayList<>(baseColumns());
    for (VectorMetadataField field : definition.metadataFields()) {
      columns.add(new PgVectorTableColumn(field.name(), PgVectorColumnType.TEXT, false));
    }
    Connection connection = database.getConnection();
    try {
      // Schema changes on their own, not in the transaction of the data.
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(true);
      try (Statement statement = connection.createStatement()) {
        statement.execute(PgVectorSqlBuilder.createExtensionSql());
        statement.execute(
            PgVectorSqlBuilder.createTableSql(table, columns, definition.dimensions()));
        for (VectorMetadataField field : definition.metadataFields()) {
          statement.execute(
              PgVectorSqlBuilder.addColumnSql(
                  table,
                  new PgVectorTableColumn(field.name(), PgVectorColumnType.TEXT, false),
                  definition.dimensions()));
        }
        if (createHnswIndex) {
          statement.execute(PgVectorSqlBuilder.createHnswIndexSql(table, metricOf(definition)));
        }
      } finally {
        connection.setAutoCommit(autoCommit);
      }
      int dimensions = embeddingDimensions(table);
      if (dimensions > 0 && dimensions != definition.dimensions()) {
        throw new HopException(
            "Table "
                + table
                + " has embeddings of "
                + dimensions
                + " dimensions instead of "
                + definition.dimensions());
      }
    } catch (SQLException e) {
      throw new HopException("Unable to create table " + table, e);
    }
  }

  /** The number of dimensions of the embedding column, -1 when it is unknown. */
  private int embeddingDimensions(String table) throws SQLException {
    try (PreparedStatement statement =
        database.getConnection().prepareStatement(PgVectorSqlBuilder.embeddingDimensionsSql())) {
      statement.setString(1, table);
      try (ResultSet resultSet = statement.executeQuery()) {
        return resultSet.next() ? resultSet.getInt(1) : -1;
      }
    }
  }

  private static List<PgVectorTableColumn> baseColumns() {
    return List.of(
        new PgVectorTableColumn("id", PgVectorColumnType.TEXT, true),
        new PgVectorTableColumn(VectorStoreFields.DOCUMENT_ID, PgVectorColumnType.TEXT, false),
        new PgVectorTableColumn(VectorStoreFields.CHUNK_INDEX, PgVectorColumnType.INTEGER, false),
        new PgVectorTableColumn(VectorStoreFields.CONTENT, PgVectorColumnType.TEXT, false),
        new PgVectorTableColumn("embedding", PgVectorColumnType.VECTOR, false));
  }

  private static VectorDistanceMetric metricOf(VectorCollectionDefinition definition) {
    return VectorDistanceMetric.fromString(definition.metric().name());
  }

  /** Writes the records in one transaction: all of them or, when the database refuses one, none. */
  @Override
  public Map<Integer, String> upsert(String collection, List<VectorRecord> records)
      throws HopException {
    if (records.isEmpty()) {
      return Map.of();
    }
    List<String> metadataColumns = new ArrayList<>(records.get(0).metadata().keySet());
    List<PgVectorTableColumn> columns = new ArrayList<>(baseColumns());
    for (String column : metadataColumns) {
      columns.add(new PgVectorTableColumn(column, PgVectorColumnType.TEXT, false));
    }
    String sql = PgVectorSqlBuilder.upsertSql(table(collection), columns);
    Connection connection = database.getConnection();
    try {
      connection.setAutoCommit(false);
      try (PreparedStatement statement = connection.prepareStatement(sql)) {
        for (VectorRecord vectorRecord : records) {
          int index = 1;
          statement.setString(index++, vectorRecord.id());
          statement.setString(index++, vectorRecord.documentId());
          statement.setLong(index++, vectorRecord.chunkIndex());
          statement.setString(index++, vectorRecord.content());
          statement.setString(
              index++, EmbeddingJsonParser.toPgVectorLiteral(vectorRecord.vector()));
          for (String column : metadataColumns) {
            statement.setString(index++, columnText(vectorRecord.metadata().get(column)));
          }
          statement.addBatch();
        }
        statement.executeBatch();
      }
      connection.commit();
      return Map.of();
    } catch (SQLException e) {
      rollbackQuietly(connection);
      SQLException cause = e.getNextException() != null ? e.getNextException() : e;
      throw new HopException(
          "Unable to write "
              + records.size()
              + " rows to "
              + table(collection)
              + ": "
              + cause.getMessage(),
          e);
    }
  }

  // Safe: the schema and table names are quoted as identifiers (PgVectorSqlBuilder.qualifiedTable)
  // and the document ids are bound as a parameter
  @SuppressWarnings("java:S2077")
  @Override
  public void deleteDocuments(String collection, List<String> documentIds) throws HopException {
    if (documentIds.isEmpty()) {
      return;
    }
    Connection connection = database.getConnection();
    try {
      connection.setAutoCommit(false);
      try (PreparedStatement statement =
          connection.prepareStatement(
              "DELETE FROM " + table(collection) + " WHERE document_id = ANY (?)")) {
        statement.setArray(1, connection.createArrayOf("text", documentIds.toArray()));
        statement.executeUpdate();
      }
      connection.commit();
    } catch (SQLException e) {
      rollbackQuietly(connection);
      throw new HopException("Unable to delete documents from " + table(collection), e);
    }
  }

  @Override
  public List<VectorSearchHit> search(VectorSearchRequest request) throws HopException {
    List<String> filterColumns = new ArrayList<>();
    for (VectorFilter filter : request.filters()) {
      filterColumns.add(filter.field());
    }
    List<String> returnColumns = new ArrayList<>();
    for (VectorMetadataField field : request.returnFields()) {
      returnColumns.add(field.name());
    }
    VectorDistanceMetric metric = VectorDistanceMetric.fromString(request.metric().name());
    String sql =
        PgVectorSqlBuilder.searchSql(
            table(request.collection()), metric, filterColumns, returnColumns);
    String vector = EmbeddingJsonParser.toPgVectorLiteral(request.vector());
    Connection connection = database.getConnection();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      int index = 1;
      statement.setString(index++, vector);
      for (VectorFilter filter : request.filters()) {
        if (VectorStoreFields.CHUNK_INDEX.equals(filter.field())) {
          statement.setLong(index++, ((Number) filter.value()).longValue());
        } else {
          statement.setString(index++, columnText(filter.value()));
        }
      }
      statement.setString(index++, vector);
      statement.setInt(index, request.topK());
      List<VectorSearchHit> hits = new ArrayList<>();
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          long chunkIndex = resultSet.getLong(VectorStoreFields.CHUNK_INDEX);
          Long chunkIndexOrNull = resultSet.wasNull() ? null : chunkIndex;
          Map<String, Object> metadata = new LinkedHashMap<>();
          for (VectorMetadataField field : request.returnFields()) {
            metadata.put(
                field.name(), field.type().fromStoredValue(resultSet.getString(field.name())));
          }
          hits.add(
              new VectorSearchHit(
                  resultSet.getString("id"),
                  resultSet.getString(VectorStoreFields.DOCUMENT_ID),
                  chunkIndexOrNull,
                  resultSet.getString(VectorStoreFields.CONTENT),
                  resultSet.getDouble("similarity"),
                  metadata));
        }
      }
      if (!connection.getAutoCommit()) {
        connection.commit();
      }
      return hits;
    } catch (SQLException e) {
      rollbackQuietly(connection);
      throw new HopException("Unable to search " + table(request.collection()), e);
    }
  }

  private void rollbackQuietly(Connection connection) {
    try {
      if (!connection.getAutoCommit()) {
        connection.rollback();
      }
    } catch (SQLException e) {
      if (log != null) {
        log.logDetailed("Unable to roll back: " + e.getMessage());
      }
    }
  }

  @Override
  public void close() {
    database.disconnect();
  }

  /** The text of a metadata value. Booleans are Y and N, as the pgvector transforms write them. */
  static String columnText(Object value) {
    if (value instanceof Boolean b) {
      return b ? "Y" : "N";
    }
    return VectorFieldType.toText(value);
  }
}
