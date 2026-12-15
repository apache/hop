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

package org.apache.hop.neo4j.execution.path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LoggingHierarchy;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.neo4j.bolt.BoltGraphConnection;
import org.apache.hop.neo4j.bolt.Neo4jGraphDialect;
import org.apache.hop.neo4j.execution.LoggingNodeMerger;
import org.apache.hop.neo4j.execution.path.base.NeoExecutionViewerTabBase;
import org.apache.hop.neo4j.logging.util.LoggingCore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.types.Node;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Neo4jContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Reads the error lineage and the lineage of the Execution information perspective from a graph
 * written by both the graph database execution information location and graph logging, see issues
 * #8704 and #9981.
 *
 * <p>Both write Execution nodes keyed on the log channel ID. The execution information location
 * merges on the ID alone and stores registrationDate as a local date time. Since Hop 2.21 graph
 * logging merges on the ID alone too, so an execution is one node. Hop 2.20 and before merged on
 * name, type and ID, which left a second node next to the one of the location, with its
 * registrationDate as a string. Those pairs still read as one path, and {@link LoggingNodeMerger}
 * merges them.
 *
 * <p>Skipped when Docker is unavailable or the Neo4j container cannot start in time.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class NeoLoggingLineageIT {

  private static final String WORKFLOW_ID = "it-8704-workflow";
  private static final String ACTION_ID = "it-8704-action";
  private static final String PIPELINE_ID = "it-8704-pipeline";
  private static final String FAILED_ID = "it-8704-failed";
  private static final String OK_ID = "it-8704-ok";
  private static final String DATABASE_ID = "it-9981-database";
  private static final List<String> EXECUTION_IDS =
      List.of(WORKFLOW_ID, ACTION_ID, PIPELINE_ID, FAILED_ID, OK_ID);

  /**
   * What the execution information location registers: a workflow whose action executes a pipeline
   * with one failed and one successful transform. Only the top level workflow has executorXml, the
   * others have a parentId. The launcher edge (action)-[:EXECUTES]->(pipeline) replaces the edge
   * from the owner.
   */
  private static final String LOCATION_NODES =
      """
      CREATE (workflow:Execution { id : $workflowId, name : 'main', executionType : 'Workflow',\
       executorXml : '<workflow/>', registrationDate : $date })
      CREATE (action:Execution { id : $actionId, name : 'load.hpl', executionType : 'Action',\
       parentId : $workflowId, registrationDate : $date })
      CREATE (pipeline:Execution { id : $pipelineId, name : 'load', executionType : 'Pipeline',\
       parentId : $workflowId, launchedById : $actionId, registrationDate : $date })
      CREATE (failed:Execution { id : $failedId, name : 'Fail', executionType : 'Transform',\
       parentId : $pipelineId, copyNr : '0', registrationDate : $date })
      CREATE (ok:Execution { id : $okId, name : 'Rows', executionType : 'Transform',\
       parentId : $pipelineId, copyNr : '0', registrationDate : $date })
      CREATE (workflow)-[:EXECUTES]->(action)
      CREATE (action)-[:EXECUTES]->(pipeline)
      CREATE (pipeline)-[:EXECUTES]->(failed)
      CREATE (pipeline)-[:EXECUTES]->(ok)
      """;

  /**
   * The nodes graph logging of Hop 2.20 wrote next to the ones of the location, as found in a
   * database both wrote to (issue #9055): its own properties, the state the location merged on the
   * ID (executionType, failed and loggingText, but not on the action), the EXECUTES edges of the
   * logging hierarchy, the edges the location linked to every node with an ID, and the
   * relationships to the logged workflow and pipeline.
   */
  private static final String HOP_2_20_LOGGING_NODES =
      """
      MATCH (workflow:Execution { id : $workflowId }), (action:Execution { id : $actionId }),\
       (pipeline:Execution { id : $pipelineId }), (failed:Execution { id : $failedId })
      CREATE (lw:Execution { id : $workflowId, name : 'main', type : 'WORKFLOW',\
       registrationDate : '2026/09/30T14:15:16', status : 'Finished', errors : 1,\
       executionType : 'Workflow', failed : true, loggingText : 'logged workflow' })
      CREATE (la:Execution { id : $actionId, name : 'load.hpl', type : 'ACTION',\
       registrationDate : '2026/09/30T14:15:16', errors : 1, loggingText : 'logged action' })
      CREATE (lp:Execution { id : $pipelineId, name : 'load', type : 'PIPELINE',\
       registrationDate : '2026/09/30T14:15:16', status : 'Finished', errors : 1,\
       executionType : 'Pipeline', failed : true })
      CREATE (lf:Execution { id : $failedId, name : 'Fail', type : 'TRANSFORM', copy : 0,\
       registrationDate : '2026/09/30T14:15:16', errors : 1, executionType : 'Transform',\
       failed : true })
      CREATE (lw)-[:EXECUTES]->(la)-[:EXECUTES]->(lp)-[:EXECUTES]->(lf)
      CREATE (workflow)-[:EXECUTES]->(la)
      CREATE (lw)-[:EXECUTES]->(action)
      CREATE (action)-[:EXECUTES]->(lp)
      CREATE (pipeline)-[:EXECUTES]->(lf)
      CREATE (lw)-[:EXECUTION_OF_WORKFLOW]->(:Workflow { name : 'main' })
      CREATE (lp)-[:EXECUTION_OF_PIPELINE]->(:Pipeline { name : 'load' })
      """;

  private static Neo4jContainer<?> neo4j;
  private static Driver driver;

  @BeforeAll
  static void setUp() {
    assumeTrue(
        DockerClientFactory.instance().isDockerAvailable(),
        "Docker is required for NeoLoggingLineageIT");

    neo4j =
        new Neo4jContainer<>(DockerImageName.parse("neo4j:5.26"))
            .withoutAuthentication()
            .withEnv("NEO4J_server_memory_heap_initial__size", "256m")
            .withEnv("NEO4J_server_memory_heap_max__size", "512m")
            .withEnv("NEO4J_server_memory_pagecache_size", "64m")
            .withStartupTimeout(Duration.ofMinutes(5));

    try {
      neo4j.start();
    } catch (Exception e) {
      abort("Neo4j container did not become ready: " + e.getMessage());
    }

    driver = GraphDatabase.driver(neo4j.getBoltUrl(), AuthTokens.none());
  }

  @AfterAll
  static void tearDown() {
    if (driver != null) {
      driver.close();
    }
    if (neo4j != null) {
      neo4j.stop();
    }
  }

  @BeforeEach
  void registerTheExecutionsAtTheLocation() {
    write("MATCH (n) DETACH DELETE n");
    write(LOCATION_NODES);
  }

  /** The location writes its state on the ID: on every node with that ID. */
  private static void markFailures() {
    write(
        "MATCH (e:Execution) WHERE e.id IN [$workflowId, $pipelineId, $failedId] SET e.failed = true");
    write("MATCH (e:Execution { id : $okId }) SET e.failed = false");
  }

  /** What graph logging writes at the end of the top level workflow, through the real code. */
  private static ILogChannel logHierarchies() throws Exception {
    LoggingObject workflow = loggingObject(LoggingObjectType.WORKFLOW, WORKFLOW_ID, "main", null);
    LoggingObject action = loggingObject(LoggingObjectType.ACTION, ACTION_ID, "load.hpl", workflow);
    LoggingObject pipeline = loggingObject(LoggingObjectType.PIPELINE, PIPELINE_ID, "load", action);
    LoggingObject failed = loggingObject(LoggingObjectType.TRANSFORM, FAILED_ID, "Fail", pipeline);
    LoggingObject ok = loggingObject(LoggingObjectType.TRANSFORM, OK_ID, "Rows", pipeline);
    // The logging hierarchy holds more than executions, such as the connection of a transform
    LoggingObject database =
        loggingObject(LoggingObjectType.DATABASE, DATABASE_ID, "warehouse", failed);
    List<LoggingHierarchy> hierarchies = new ArrayList<>();
    for (LoggingObject loggingObject : List.of(workflow, action, pipeline, failed, ok, database)) {
      hierarchies.add(new LoggingHierarchy(WORKFLOW_ID, loggingObject));
    }

    ILogChannel log = mock(ILogChannel.class);
    // Through a graph connection, as graph logging does. Closing it closes its own driver.
    //
    Driver loggingDriver = GraphDatabase.driver(neo4j.getBoltUrl(), AuthTokens.none());
    try (IGraphConnection connection = graphConnection(loggingDriver, log)) {
      connection.executeWrite(
          tx -> {
            LoggingCore.writeHierarchies(log, tx, hierarchies, WORKFLOW_ID);
            return null;
          });
    }
    return log;
  }

  private static IGraphConnection graphConnection(Driver graphDriver, ILogChannel log) {
    return new BoltGraphConnection(
        graphDriver, graphDriver.session(), Neo4jGraphDialect.INSTANCE, log);
  }

  private static LoggingObject loggingObject(
      LoggingObjectType type, String id, String name, LoggingObject parent) {
    LoggingObject loggingObject = new LoggingObject(name);
    loggingObject.setObjectType(type);
    loggingObject.setLogChannelId(id);
    loggingObject.setObjectName(name);
    loggingObject.setParent(parent);
    loggingObject.setRegistrationDate(new Date());
    return loggingObject;
  }

  @Test
  void graphLoggingWritesTheNodeOfTheLocation() throws Exception {
    ILogChannel log = logHierarchies();
    markFailures();
    verify(log, never()).logError(anyString(), any(Throwable.class));

    for (String id : EXECUTION_IDS) {
      List<Node> nodes = nodes(id);
      assertEquals(1, nodes.size(), "Execution nodes with id " + id);
      Node node = nodes.get(0);
      // Both property sets on the one node
      assertNotNull(node.get("executionType").asString(null), id);
      assertNotNull(node.get("type").asString(null), id);
      // The location's registration date, not the string of graph logging
      assertInstanceOf(
          LocalDateTime.class, node.get("registrationDate").asObject(), "registrationDate " + id);
    }
    // The connection of the transform is a node of graph logging only
    assertEquals(1, nodes(DATABASE_ID).size());
    assertEquals(
        List.of(WORKFLOW_ID, ACTION_ID, PIPELINE_ID, FAILED_ID, DATABASE_ID),
        readPaths(
                "MATCH p = (:Execution { id : $executionId })-[:EXECUTES*]->(:Execution { id : '"
                    + DATABASE_ID
                    + "' }) RETURN p",
                WORKFLOW_ID)
            .get(0)
            .stream()
            .map(NeoLoggingLineageIT::id)
            .toList());

    // The failed transform is still a leaf for the error lineage, the database node doesn't count
    assertOnePath(NeoExecutionViewerTabBase.buildPathToFailedCypher(), WORKFLOW_ID);
    assertOnePath(NeoExecutionViewerTabBase.buildPathToRootCypher(true), FAILED_ID);
  }

  @Test
  void pairsWrittenByHop220ReadAsOnePath() {
    markFailures();
    write(HOP_2_20_LOGGING_NODES);

    assertEquals(2, nodes(FAILED_ID).size());
    assertOnePath(NeoExecutionViewerTabBase.buildPathToFailedCypher(), WORKFLOW_ID);
    assertOnePath(NeoExecutionViewerTabBase.buildPathToRootCypher(true), FAILED_ID);
  }

  @Test
  void mergingThePairsOfHop220LeavesOneNodePerExecution() throws Exception {
    markFailures();
    write(HOP_2_20_LOGGING_NODES);

    ILogChannel log = mock(ILogChannel.class);
    Driver mergeDriver = GraphDatabase.driver(neo4j.getBoltUrl(), AuthTokens.none());
    try (IGraphConnection connection = graphConnection(mergeDriver, log)) {
      assertEquals(4L, LoggingNodeMerger.countPairs(connection));
      // A batch of 3 makes the pairs go over two batches
      assertEquals(4L, LoggingNodeMerger.mergeAll(connection, null, 3));
      assertEquals(0L, LoggingNodeMerger.countPairs(connection));
      assertEquals(0L, LoggingNodeMerger.mergeAll(connection, null, 3));
    }

    for (String id : EXECUTION_IDS) {
      assertEquals(1, nodes(id).size(), "Execution nodes with id " + id);
    }
    Node workflow = nodes(WORKFLOW_ID).get(0);
    // The properties of graph logging, and the location's value where both had one
    assertEquals("WORKFLOW", workflow.get("type").asString());
    assertEquals("Finished", workflow.get("status").asString());
    assertEquals(1L, workflow.get("errors").asLong());
    assertEquals("<workflow/>", workflow.get("executorXml").asString());
    assertInstanceOf(LocalDateTime.class, workflow.get("registrationDate").asObject());
    Node action = nodes(ACTION_ID).get(0);
    assertEquals("ACTION", action.get("type").asString());
    assertEquals("logged action", action.get("loggingText").asString());
    assertEquals(ACTION_ID, id(action));

    // The relationships of graph logging moved, without doubles
    assertEquals(
        1L,
        count(
            "MATCH (:Execution { id : $workflowId })-[r:EXECUTION_OF_WORKFLOW]->(:Workflow)"
                + " RETURN count(r)"));
    assertEquals(
        1L,
        count(
            "MATCH (:Execution { id : $pipelineId })-[r:EXECUTION_OF_PIPELINE]->(:Pipeline)"
                + " RETURN count(r)"));
    assertEquals(4L, count("MATCH (:Execution)-[r:EXECUTES]->(:Execution) RETURN count(r)"));

    assertOnePath(NeoExecutionViewerTabBase.buildPathToFailedCypher(), WORKFLOW_ID);
    assertOnePath(NeoExecutionViewerTabBase.buildPathToRootCypher(true), FAILED_ID);
  }

  private static void assertOnePath(String cypher, String executionId) {
    List<List<Node>> paths = readPaths(cypher, executionId);
    assertEquals(1, paths.size(), cypher);
    assertEquals(
        List.of(WORKFLOW_ID, ACTION_ID, PIPELINE_ID, FAILED_ID),
        paths.get(0).stream().map(NeoLoggingLineageIT::id).toList());
    // Read every date the way the Error lineage and Lineage tabs do
    for (Node node : paths.get(0)) {
      assertNotNull(
          LoggingCore.getDateValue(node.asMap(), "registrationDate"),
          "No registration date for execution " + id(node));
      assertNotNull(node.get("executionType").asString(null), "Not a location node: " + id(node));
    }
  }

  private static String id(Node node) {
    return node.get("id").asString();
  }

  private static Map<String, Object> parameters() {
    return Map.of(
        "workflowId", WORKFLOW_ID,
        "actionId", ACTION_ID,
        "pipelineId", PIPELINE_ID,
        "failedId", FAILED_ID,
        "okId", OK_ID,
        "date", LocalDateTime.of(2026, 9, 30, 14, 15, 16));
  }

  private static void write(String cypher) {
    try (Session session = driver.session()) {
      session.executeWrite(
          tx -> {
            tx.run(cypher, parameters());
            return null;
          });
    }
  }

  private static long count(String cypher) {
    try (Session session = driver.session()) {
      return session.executeRead(tx -> tx.run(cypher, parameters()).single().get(0).asLong());
    }
  }

  private static List<Node> nodes(String id) {
    try (Session session = driver.session()) {
      return session.executeRead(
          tx ->
              tx.run("MATCH (n:Execution { id : $id }) RETURN n", Map.of("id", id)).list().stream()
                  .map(record -> record.get(0).asNode())
                  .toList());
    }
  }

  private static List<List<Node>> readPaths(String cypher, String executionId) {
    try (Session session = driver.session()) {
      List<Record> records =
          session.executeRead(tx -> tx.run(cypher, Map.of("executionId", executionId)).list());
      List<List<Node>> paths = new ArrayList<>();
      for (Record record : records) {
        List<Node> path = new ArrayList<>();
        record.get(0).asPath().nodes().forEach(path::add);
        paths.add(path);
      }
      return paths;
    }
  }
}
