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

package org.apache.hop.mcp.store.sqlite;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpStoreCapability;

/** An open SQLite knowledge store. */
public class SqliteMcpKnowledgeStoreConnection implements IMcpKnowledgeStoreConnection {

  /** Raise it, and migrate in {@link #initialize()}, when the tables change. */
  static final int SCHEMA_VERSION = 2;

  /** How long a write waits for another connection that is writing, in milliseconds. */
  static final int BUSY_TIMEOUT_MS = 30_000;

  private static final String[] TABLES = {"mcp_edge", "mcp_node", "mcp_source", "mcp_store_info"};

  private static final String[] CREATE_STATEMENTS = {
    "CREATE TABLE IF NOT EXISTS mcp_store_info (name TEXT PRIMARY KEY, value TEXT)",
    "CREATE TABLE IF NOT EXISTS mcp_source ("
        + "source_id TEXT PRIMARY KEY, project TEXT, content_hash TEXT NOT NULL, "
        + "harvested_at TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS mcp_source_project ON mcp_source (project)",
    "CREATE TABLE IF NOT EXISTS mcp_node ("
        + "id TEXT PRIMARY KEY, project TEXT, label TEXT NOT NULL, name TEXT, "
        + "source_id TEXT NOT NULL, properties TEXT, text_content TEXT)",
    "CREATE INDEX IF NOT EXISTS mcp_node_source ON mcp_node (source_id)",
    "CREATE INDEX IF NOT EXISTS mcp_node_label ON mcp_node (project, label)",
    "CREATE TABLE IF NOT EXISTS mcp_edge ("
        + "from_id TEXT NOT NULL, type TEXT NOT NULL, to_id TEXT NOT NULL, "
        + "source_id TEXT NOT NULL, PRIMARY KEY (from_id, type, to_id))",
    "CREATE INDEX IF NOT EXISTS mcp_edge_to ON mcp_edge (to_id)",
    "CREATE INDEX IF NOT EXISTS mcp_edge_source ON mcp_edge (source_id)",
  };

  private static final String NODE_COLUMNS =
      "id, project, label, name, source_id, properties, text_content";

  /** The most source ids in one query: SQLite takes at least 999 parameters. */
  static final int MAX_IDS_PER_QUERY = 500;

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final Database database;
  private final Connection connection;

  SqliteMcpKnowledgeStoreConnection(Database database) throws HopException {
    this.database = database;
    this.connection = database.getConnection();
    if (connection == null) {
      throw new HopException("The SQLite MCP knowledge store did not open a connection");
    }
    try (Statement statement = connection.createStatement()) {
      // Another harvest, or a reader such as the MCP server, may be using the same file: wait for
      // it instead of failing with SQLITE_BUSY. In WAL mode readers don't block the writer.
      statement.execute("PRAGMA busy_timeout = " + BUSY_TIMEOUT_MS);
      statement.execute("PRAGMA journal_mode = WAL");
    } catch (SQLException e) {
      throw new HopException("Unable to set up the SQLite MCP knowledge store", e);
    }
  }

  @SuppressWarnings("java:S2077") // the table names are constants
  @Override
  public void initialize() throws HopException {
    inTransaction(
        () -> {
          try (Statement statement = connection.createStatement()) {
            statement.execute(CREATE_STATEMENTS[0]);
            Integer stored = readSchemaVersion();
            if (stored != null && stored < SCHEMA_VERSION) {
              // The store only holds what a harvest writes: start again, the next harvest fills it.
              for (String table : TABLES) {
                statement.execute("DROP TABLE IF EXISTS " + table);
              }
              statement.execute(CREATE_STATEMENTS[0]);
            }
            for (String sql : CREATE_STATEMENTS) {
              statement.execute(sql);
            }
          }
          Integer version = readSchemaVersion();
          if (version != null && version > SCHEMA_VERSION) {
            throw new HopException(
                "The MCP knowledge store was written by a newer Hop (schema version "
                    + version
                    + ", this Hop knows "
                    + SCHEMA_VERSION
                    + ")");
          }
          if (version == null) {
            try (PreparedStatement insert =
                connection.prepareStatement(
                    "INSERT INTO mcp_store_info (name, value) VALUES ('schema_version', ?)")) {
              insert.setString(1, Integer.toString(SCHEMA_VERSION));
              insert.executeUpdate();
            }
          }
        });
  }

  private Integer readSchemaVersion() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT value FROM mcp_store_info WHERE name = 'schema_version'")) {
      return resultSet.next() ? Integer.valueOf(resultSet.getString(1)) : null;
    }
  }

  @Override
  public Map<String, String> getSourceHashes(String project) throws HopException {
    Map<String, String> hashes = new TreeMap<>();
    String sql =
        project == null
            ? "SELECT source_id, content_hash FROM mcp_source WHERE project IS NULL"
            : "SELECT source_id, content_hash FROM mcp_source WHERE project = ?";
    try (PreparedStatement select = connection.prepareStatement(sql)) {
      if (project != null) {
        select.setString(1, project);
      }
      try (ResultSet resultSet = select.executeQuery()) {
        while (resultSet.next()) {
          hashes.put(resultSet.getString(1), resultSet.getString(2));
        }
      }
    } catch (SQLException e) {
      throw new HopException("Unable to read the sources of the MCP knowledge store", e);
    }
    return hashes;
  }

  @Override
  public Map<String, Instant> getHarvestTimes(Collection<String> sourceIds) throws HopException {
    List<String> ids = new ArrayList<>(new TreeSet<>(sourceIds));
    Map<String, Instant> times = new HashMap<>();
    for (int from = 0; from < ids.size(); from += MAX_IDS_PER_QUERY) {
      List<String> chunk = ids.subList(from, Math.min(ids.size(), from + MAX_IDS_PER_QUERY));
      String sql =
          "SELECT source_id, harvested_at FROM mcp_source WHERE source_id IN ("
              + String.join(", ", Collections.nCopies(chunk.size(), "?"))
              + ")";
      try (PreparedStatement select = connection.prepareStatement(sql)) {
        for (int i = 0; i < chunk.size(); i++) {
          select.setString(i + 1, chunk.get(i));
        }
        try (ResultSet resultSet = select.executeQuery()) {
          while (resultSet.next()) {
            try {
              times.put(resultSet.getString(1), Instant.parse(resultSet.getString(2)));
            } catch (DateTimeParseException e) {
              // Not a time this store wrote: leave it out
            }
          }
        }
      } catch (SQLException e) {
        throw new HopException("Unable to read the harvest times of the MCP knowledge store", e);
      }
    }
    return times;
  }

  @Override
  public Set<String> getProjects() throws HopException {
    Set<String> projects = new TreeSet<>();
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT DISTINCT project FROM mcp_source WHERE project IS NOT NULL")) {
      while (resultSet.next()) {
        projects.add(resultSet.getString(1));
      }
    } catch (SQLException e) {
      throw new HopException("Unable to read the projects of the MCP knowledge store", e);
    }
    return projects;
  }

  @Override
  public void write(List<HarvestSource> replace, Collection<String> delete) throws HopException {
    inTransaction(
        () -> {
          for (String sourceId : delete) {
            deleteSourceRows(sourceId);
          }
          for (HarvestSource source : replace) {
            insertSource(source);
          }
        });
  }

  private void insertSource(HarvestSource source) throws SQLException, HopException {
    deleteSourceRows(source.sourceId());
    try (PreparedStatement insertNode =
        connection.prepareStatement(
            "INSERT OR REPLACE INTO mcp_node ("
                + NODE_COLUMNS
                + ") VALUES (?, ?, ?, ?, ?, ?, ?)")) {
      for (HarvestNode node : source.nodes()) {
        insertNode.setString(1, node.id());
        insertNode.setString(2, node.project());
        insertNode.setString(3, node.label());
        insertNode.setString(4, node.name());
        insertNode.setString(5, source.sourceId());
        insertNode.setString(6, toJson(node.properties()));
        insertNode.setString(7, node.textContent());
        insertNode.addBatch();
      }
      insertNode.executeBatch();
    }
    try (PreparedStatement insertEdge =
        connection.prepareStatement(
            "INSERT OR REPLACE INTO mcp_edge (from_id, type, to_id, source_id) "
                + "VALUES (?, ?, ?, ?)")) {
      for (HarvestEdge edge : source.edges()) {
        insertEdge.setString(1, edge.fromId());
        insertEdge.setString(2, edge.type());
        insertEdge.setString(3, edge.toId());
        insertEdge.setString(4, source.sourceId());
        insertEdge.addBatch();
      }
      insertEdge.executeBatch();
    }
    try (PreparedStatement insertSource =
        connection.prepareStatement(
            "INSERT INTO mcp_source (source_id, project, content_hash, harvested_at) "
                + "VALUES (?, ?, ?, ?)")) {
      insertSource.setString(1, source.sourceId());
      insertSource.setString(2, source.project());
      insertSource.setString(3, source.contentHash());
      insertSource.setString(4, Instant.now().toString());
      insertSource.executeUpdate();
    }
  }

  @SuppressWarnings("java:S2077") // the table names are constants
  private void deleteSourceRows(String sourceId) throws SQLException {
    for (String table : new String[] {"mcp_edge", "mcp_node", "mcp_source"}) {
      try (PreparedStatement delete =
          connection.prepareStatement("DELETE FROM " + table + " WHERE source_id = ?")) {
        delete.setString(1, sourceId);
        delete.executeUpdate();
      }
    }
  }

  @Override
  public HarvestNode getNode(String id) throws HopException {
    List<HarvestNode> nodes =
        queryNodes("SELECT " + NODE_COLUMNS + " FROM mcp_node WHERE id = ?", id);
    return nodes.isEmpty() ? null : nodes.get(0);
  }

  @Override
  public List<HarvestEdge> getEdges(String nodeId) throws HopException {
    List<HarvestEdge> edges = new ArrayList<>();
    try (PreparedStatement select =
        connection.prepareStatement(
            "SELECT from_id, type, to_id FROM mcp_edge WHERE from_id = ? OR to_id = ? "
                + "ORDER BY from_id, type, to_id")) {
      select.setString(1, nodeId);
      select.setString(2, nodeId);
      try (ResultSet resultSet = select.executeQuery()) {
        while (resultSet.next()) {
          edges.add(
              new HarvestEdge(
                  resultSet.getString(1), resultSet.getString(2), resultSet.getString(3)));
        }
      }
    } catch (SQLException e) {
      throw new HopException("Unable to read the edges of node '" + nodeId + "'", e);
    }
    return edges;
  }

  @Override
  public List<HarvestNode> findNodes(String project, String label) throws HopException {
    if (project == null) {
      return queryNodes(
          "SELECT "
              + NODE_COLUMNS
              + " FROM mcp_node WHERE project IS NULL AND label = ? "
              + "ORDER BY id",
          label);
    }
    return queryNodes(
        "SELECT " + NODE_COLUMNS + " FROM mcp_node WHERE project = ? AND label = ? ORDER BY id",
        project,
        label);
  }

  @Override
  public Set<McpStoreCapability> getCapabilities() {
    return EnumSet.of(McpStoreCapability.SEARCH);
  }

  @Override
  public List<HarvestNode> searchNodes(String project, String text, String label, int limit)
      throws HopException {
    // SQLite's LIKE ignores the case of ASCII letters.
    String pattern = "%" + escapeLike(StringUtils.defaultString(text)) + "%";
    List<String> parameters = new ArrayList<>();
    StringBuilder sql =
        new StringBuilder("SELECT ")
            .append(NODE_COLUMNS)
            .append(" FROM mcp_node WHERE ")
            .append(project == null ? "project IS NULL" : "project = ?");
    if (project != null) {
      parameters.add(project);
    }
    if (label != null) {
      sql.append(" AND label = ?");
      parameters.add(label);
    }
    sql.append(
            " AND (name LIKE ? ESCAPE '\\' OR text_content LIKE ? ESCAPE '\\')"
                + " ORDER BY id LIMIT ")
        .append(Math.max(0, limit));
    parameters.add(pattern);
    parameters.add(pattern);
    return queryNodes(sql.toString(), parameters.toArray(new String[0]));
  }

  private static String escapeLike(String text) {
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
  }

  private List<HarvestNode> queryNodes(String sql, String... parameters) throws HopException {
    List<HarvestNode> nodes = new ArrayList<>();
    try (PreparedStatement select = connection.prepareStatement(sql)) {
      for (int i = 0; i < parameters.length; i++) {
        select.setString(i + 1, parameters[i]);
      }
      try (ResultSet resultSet = select.executeQuery()) {
        while (resultSet.next()) {
          nodes.add(
              new HarvestNode(
                  resultSet.getString(1),
                  resultSet.getString(2),
                  resultSet.getString(3),
                  resultSet.getString(4),
                  resultSet.getString(5),
                  fromJson(resultSet.getString(6)),
                  resultSet.getString(7)));
        }
      }
    } catch (SQLException e) {
      throw new HopException("Unable to read nodes from the MCP knowledge store", e);
    }
    return nodes;
  }

  private static String toJson(Map<String, String> properties) throws HopException {
    try {
      return MAPPER.writeValueAsString(new TreeMap<>(properties));
    } catch (JsonProcessingException e) {
      throw new HopException("Unable to write node properties", e);
    }
  }

  private static Map<String, String> fromJson(String json) throws HopException {
    if (StringUtils.isEmpty(json)) {
      return Map.of();
    }
    try {
      return MAPPER.readValue(json, new TypeReference<LinkedHashMap<String, String>>() {});
    } catch (JsonProcessingException e) {
      throw new HopException("Unable to read node properties", e);
    }
  }

  @FunctionalInterface
  private interface SqlWork {
    void run() throws SQLException, HopException;
  }

  private void inTransaction(SqlWork work) throws HopException {
    try {
      boolean autoCommit = connection.getAutoCommit();
      connection.setAutoCommit(false);
      try {
        work.run();
        connection.commit();
      } catch (SQLException | HopException | RuntimeException e) {
        connection.rollback();
        throw e;
      } finally {
        connection.setAutoCommit(autoCommit);
      }
    } catch (SQLException e) {
      throw new HopException("Error writing to the MCP knowledge store", e);
    }
  }

  @Override
  public void close() {
    database.disconnect();
  }
}
