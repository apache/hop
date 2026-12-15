/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.neo4j.execution;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphTransaction;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.neo4j.logging.util.LoggingCore;

/**
 * Merges the Execution nodes graph logging wrote next to the ones of the graph database execution
 * information location into the location's nodes (issue #9981).
 *
 * <p>Before Hop 2.21 graph logging merged its Execution nodes on name, type and id, the location on
 * the id alone. In a database both wrote to, an execution has two nodes with the same id: the
 * location's node, without a {@code type}, and the logging node. For each such pair the
 * relationships of the logging node move to the location's node, the properties of the logging node
 * are copied onto it, and the logging node is removed. Where both nodes have a property, the
 * location's value is kept.
 *
 * <p>The pairs are handled in batches, in the order of their id. A batch is one transaction where
 * the database has those. Every step can be repeated, so after an interruption another run
 * continues with the pairs that are left.
 */
public final class LoggingNodeMerger {
  private static final Class<?> PKG = LoggingNodeMerger.class;

  /** Pairs handled per transaction. */
  public static final int DEFAULT_BATCH_SIZE = 500;

  /** A relationship type which can be put in a statement as it is. */
  private static final Pattern PLAIN_RELATIONSHIP_TYPE = Pattern.compile("[A-Za-z_]\\w*");

  /** Node {@code l} is a node written by graph logging alone. */
  private static final String LOGGING_NODE = NeoExecutionInfoLocation.loggingNodeCondition("l");

  /** Node {@code n} is the location's node of a pair. */
  private static final String LOCATION_NODE = "n.type IS NULL ";

  private LoggingNodeMerger() {
    // Static methods only
  }

  /** The number of executions with a logging node next to the location's node. */
  static String countPairsCypher() {
    return "MATCH (l:Execution) WHERE "
        + LOGGING_NODE
        + "MATCH (n:Execution) WHERE n.id = l.id AND "
        + LOCATION_NODE
        + "RETURN count(DISTINCT l.id) AS pairs";
  }

  /** The ids of the next pairs: after {@code $after}, at most {@code $limit}, in order. */
  static String pairIdsCypher() {
    return "MATCH (l:Execution) WHERE l.id > $after AND "
        + LOGGING_NODE
        + "MATCH (n:Execution) WHERE n.id = l.id AND "
        + LOCATION_NODE
        + "RETURN DISTINCT l.id AS id ORDER BY id LIMIT $limit";
  }

  /**
   * The types of the outgoing or incoming relationships of the logging nodes of {@code $ids}. The
   * variable isn't called id: on Apache AGE that clashes with the id column of a vertex.
   */
  static String relationshipTypesCypher(boolean outgoing) {
    return "UNWIND $ids AS pairId "
        + (outgoing ? "MATCH (l:Execution)-[r]->() " : "MATCH ()-[r]->(l:Execution) ")
        + "WHERE l.id = pairId AND "
        + LOGGING_NODE
        + "RETURN DISTINCT type(r) AS relationshipType";
  }

  /**
   * Recreate the relationships of one type of the logging nodes of {@code $ids} on the location's
   * nodes. A relationship between the two nodes of a pair is left out. A relationship to the
   * logging node of another pair is moved again when that pair is merged.
   *
   * @param relationshipType The relationship type, quoted where needed
   */
  static String moveRelationshipsCypher(String relationshipType, boolean outgoing) {
    String relationship = "-[:" + relationshipType + "]->";
    // The relationship is matched together with the logging node: FalkorDB fails with "Invalid
    // node id" on a MERGE after a relationship is matched from a node of an earlier MATCH.
    //
    return "UNWIND $ids AS pairId "
        + "MATCH "
        + (outgoing
            ? "(l:Execution)" + relationship + "(o) "
            : "(o)" + relationship + "(l:Execution) ")
        + "WHERE l.id = pairId AND "
        + LOGGING_NODE
        + "MATCH (n:Execution) WHERE n.id = pairId AND "
        + LOCATION_NODE
        + "AND o <> n "
        + "MERGE "
        + (outgoing ? "(n)" + relationship + "(o) " : "(o)" + relationship + "(n) ");
  }

  /**
   * Copy the properties of the logging nodes of {@code $ids} onto the location's nodes, keeping the
   * location's value where both have one, and remove the logging nodes.
   */
  static String mergePropertiesAndRemoveCypher() {
    return "UNWIND $ids AS pairId "
        + "MATCH (n:Execution) WHERE n.id = pairId AND "
        + LOCATION_NODE
        + "MATCH (l:Execution) WHERE l.id = pairId AND "
        + LOGGING_NODE
        + "WITH n, l, properties(n) AS own, properties(l) AS logged "
        + "DETACH DELETE l "
        + "SET n += logged "
        + "SET n += own "
        + "RETURN count(DISTINCT n) AS merged";
  }

  /** A relationship type for a statement, between backticks when it isn't a plain name. */
  static String quoteRelationshipType(String relationshipType) {
    if (PLAIN_RELATIONSHIP_TYPE.matcher(relationshipType).matches()) {
      return relationshipType;
    }
    return "`" + relationshipType.replace("`", "``") + "`";
  }

  /** The number of executions which have a logging node next to the location's node. */
  public static long countPairs(IGraphConnection connection) throws HopException {
    List<Map<String, Object>> rows =
        connection.executeRead(transaction -> transaction.execute(countPairsCypher(), Map.of()));
    if (rows.isEmpty()) {
      return 0L;
    }
    Long pairs = LoggingCore.getLongValue(rows.get(0), "pairs");
    return pairs == null ? 0L : pairs;
  }

  /**
   * Merge every pair, in batches.
   *
   * @param connection The connection of the execution information location
   * @param monitor Receives the progress and can cancel between batches, may be null
   * @param batchSize The pairs per transaction
   * @return the number of executions merged
   */
  public static long mergeAll(IGraphConnection connection, IProgressMonitor monitor, int batchSize)
      throws HopException {
    long total = countPairs(connection);
    if (monitor != null) {
      monitor.beginTask(
          BaseMessages.getString(PKG, "LoggingNodeMerger.Task", Long.toString(total)),
          (int) Math.min(total, Integer.MAX_VALUE));
    }
    long merged = 0L;
    String after = "";
    try {
      while (monitor == null || !monitor.isCanceled()) {
        List<String> ids = nextPairIds(connection, after, batchSize);
        if (ids.isEmpty()) {
          break;
        }
        merged += connection.executeWrite(transaction -> mergeBatch(transaction, ids));
        after = ids.get(ids.size() - 1);
        if (monitor != null) {
          monitor.worked(ids.size());
          monitor.subTask(
              BaseMessages.getString(
                  PKG, "LoggingNodeMerger.Progress", Long.toString(merged), Long.toString(total)));
        }
      }
    } finally {
      if (monitor != null) {
        monitor.done();
      }
    }
    return merged;
  }

  /** The ids of the next pairs after the given id, in order. */
  static List<String> nextPairIds(IGraphConnection connection, String after, int batchSize)
      throws HopException {
    Map<String, Object> parameters = Map.of("after", after, "limit", (long) batchSize);
    List<String> ids = new ArrayList<>();
    for (Map<String, Object> row :
        connection.executeRead(transaction -> transaction.execute(pairIdsCypher(), parameters))) {
      String id = LoggingCore.getStringValue(row, "id");
      if (id != null) {
        ids.add(id);
      }
    }
    return ids;
  }

  /**
   * Merge the pairs of one batch: the relationships first, then the properties.
   *
   * @return the number of location nodes which received the properties of a logging node
   */
  static long mergeBatch(IGraphTransaction transaction, List<String> ids) throws HopException {
    Map<String, Object> parameters = Map.of("ids", ids);
    for (boolean outgoing : new boolean[] {true, false}) {
      Set<String> relationshipTypes = new LinkedHashSet<>();
      for (Map<String, Object> row :
          transaction.execute(relationshipTypesCypher(outgoing), parameters)) {
        String relationshipType = LoggingCore.getStringValue(row, "relationshipType");
        if (relationshipType != null) {
          relationshipTypes.add(relationshipType);
        }
      }
      for (String relationshipType : relationshipTypes) {
        transaction.execute(
            moveRelationshipsCypher(quoteRelationshipType(relationshipType), outgoing), parameters);
      }
    }
    List<Map<String, Object>> rows =
        transaction.execute(mergePropertiesAndRemoveCypher(), parameters);
    if (rows.isEmpty()) {
      return 0L;
    }
    Long merged = LoggingCore.getLongValue(rows.get(0), "merged");
    return merged == null ? 0L : merged;
  }
}
