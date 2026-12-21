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
package org.apache.hop.neo4j.transforms.gencsv;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.neo4j.core.data.GraphData;
import org.apache.hop.neo4j.core.data.GraphNodeData;
import org.apache.hop.neo4j.core.data.GraphPropertyData;
import org.apache.hop.neo4j.core.data.GraphPropertyDataType;
import org.apache.hop.neo4j.core.data.GraphRelationshipData;
import org.apache.hop.neo4j.core.value.ValueMetaGraph;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GenerateCsvTest {

  private TransformMockHelper<GenerateCsvMeta, GenerateCsvData> helper;
  private GenerateCsvData data;
  private GenerateCsv generateCsv;

  @TempDir Path baseFolder;

  @BeforeAll
  static void beforeAll() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>("Generate CSV", GenerateCsvMeta.class, GenerateCsvData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    data = new GenerateCsvData();
    generateCsv =
        new GenerateCsv(
            helper.transformMeta,
            new GenerateCsvMeta(),
            data,
            0,
            helper.pipelineMeta,
            helper.pipeline);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  /**
   * With a uniqueness strategy, an empty graph value failed with an NPE. It now adds nothing, as
   * the path without a uniqueness strategy already did.
   */
  @Test
  void emptyGraphValueAddsNothingToTheBuffer() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaGraph("graph"));
    data.graphFieldIndex = 0;
    data.indexedGraphData =
        new IndexedGraphData(UniquenessStrategy.First, UniquenessStrategy.First);

    assertDoesNotThrow(() -> generateCsv.addRowToBuffer(rowMeta, new Object[] {null}));
    assertTrue(data.indexedGraphData.getNodes().isEmpty());
    assertTrue(data.indexedGraphData.getRelationships().isEmpty());
  }

  /** A node property without a type failed with an NPE while building the error message. */
  @Test
  void nodePropertyWithoutTypeNamesTheProperty() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                generateCsv.writeNodeCsvHeader(
                    new ByteArrayOutputStream(), List.of(new IdType("age", null)), "id"));
    assertTrue(e.getMessage().contains("Property 'age' has no data type"), e.getMessage());
  }

  /** A relationship property without a type failed with an NPE while building the message. */
  @Test
  void relationshipPropertyWithoutTypeNamesTheProperty() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                generateCsv.writeRelsCsvHeader(
                    new ByteArrayOutputStream(),
                    List.of(new IdType("since", null)),
                    new HashMap<>()));
    assertTrue(e.getMessage().contains("Property 'since' has no data type"), e.getMessage());
  }

  /**
   * Graph output left a null node property out of the graph data: a later node without it failed
   * with an NPE on {@code isPrimary()}. It now gets an empty field, as a null value does: a quoted
   * empty string would make neo4j-admin import set an empty string.
   */
  @Test
  void laterNodeWithoutAPropertyGetsAnEmptyValue() throws Exception {
    writeGraphs(
        graph(person("1", primary("id", "1"), property("name", "Ann"))),
        graph(person("2", primary("id", "2"))),
        graph(person("3", primary("id", "3"), property("name", null))));

    assertEquals(
        List.of(
            "id:ID,name:string,:LABEL", "\"1\",\"Ann\",Person", "\"2\",,Person", "\"3\",,Person"),
        readFile("nodes-p-t-Person-0.csv"));
  }

  /** The ID column keeps writing a null String ID as a quoted empty string, as before. */
  @Test
  void nullIdIsAQuotedEmptyString() throws Exception {
    writeGraphs(
        graph(
            person(
                "1",
                new GraphPropertyData("id", null, GraphPropertyDataType.String, true),
                property("name", "Ann"))));

    assertEquals(
        List.of("id:ID,name:string,:LABEL", "\"\",\"Ann\",Person"),
        readFile("nodes-p-t-Person-0.csv"));
  }

  /** An empty string stays a quoted empty string, unlike a null value. */
  @Test
  void emptyStringIsQuoted() throws Exception {
    writeGraphs(graph(person("1", primary("id", "1"), property("name", ""))));

    assertEquals(
        List.of("id:ID,name:string,:LABEL", "\"1\",\"\",Person"),
        readFile("nodes-p-t-Person-0.csv"));
  }

  /**
   * The header was built from the first node only: a later node with a property the first one
   * didn't have failed with an NPE. The header now has the properties of every node of the graph.
   */
  @Test
  void firstNodeWithoutAPropertyStillGetsItsColumn() throws Exception {
    writeGraphs(
        graph(
            person("1", primary("id", "1")),
            person("2", primary("id", "2"), property("name", "Bob"))));

    assertEquals(
        List.of("id:ID,name:string,:LABEL", "\"1\",,Person", "\"2\",\"Bob\",Person"),
        readFile("nodes-p-t-Person-0.csv"));
  }

  /** A property that isn't in a header written before is named, instead of an NPE. */
  @Test
  void nodePropertyMissingFromAWrittenHeaderIsNamed() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                writeGraphs(
                    graph(person("1", primary("id", "1"))),
                    graph(person("2", primary("id", "2"), property("name", "Bob")))));
    assertTrue(e.getMessage().contains("Node property 'name' is not a column"), e.getMessage());
  }

  /** A property without a data type in the graph data is named, as for the header alone. */
  @Test
  void nodePropertyWithoutTypeInTheGraphIsNamed() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                writeGraphs(
                    graph(
                        person(
                            "1",
                            primary("id", "1"),
                            new GraphPropertyData("age", 1L, null, false)))));
    assertTrue(e.getMessage().contains("Property 'age' has no data type"), e.getMessage());
  }

  /** A second primary property is written in its column of the header, not left out. */
  @Test
  void secondPrimaryPropertyIsWrittenInItsColumn() throws Exception {
    writeGraphs(
        graph(person("1", primary("id", "1"), primary("tenant", "T1"), property("name", "Ann"))));

    assertEquals(
        List.of("id:ID,tenant:string,name:string,:LABEL", "\"1\",\"T1\",\"Ann\",Person"),
        readFile("nodes-p-t-Person-0.csv"));
  }

  /** The header of a relationships file has the properties of every relationship of the graph. */
  @Test
  void firstRelationshipWithoutAPropertyStillGetsItsColumn() throws Exception {
    GraphData graph = graph();
    graph.getRelationships().add(knows("1", "2"));
    graph.getRelationships().add(knows("2", "3", property("since", "2020")));
    writeGraphs(graph);

    assertEquals(
        List.of(
            ":START_ID,since:string,:END_ID,:TYPE",
            "\"1\",,\"2\",KNOWS",
            "\"2\",\"2020\",\"3\",KNOWS"),
        readFile("rels-p-t-KNOWS-0.csv"));
  }

  /** A relationship property that isn't in a header written before is named, instead of an NPE. */
  @Test
  void relationshipPropertyMissingFromAWrittenHeaderIsNamed() {
    GraphData first = graph();
    first.getRelationships().add(knows("1", "2"));
    GraphData second = graph();
    second.getRelationships().add(knows("2", "3", property("since", "2020")));

    HopException e = assertThrows(HopException.class, () -> writeGraphs(first, second));
    assertTrue(
        e.getMessage().contains("Relationship property 'since' is not a column"), e.getMessage());
  }

  /** Write the graphs as the rows of a pipeline without a uniqueness strategy would. */
  private void writeGraphs(GraphData... graphs) throws HopException, IOException {
    generateCsv.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, "0");
    data.fileMap = new HashMap<>();
    data.filesPrefix = "test";
    data.importFolder = baseFolder.toString() + "/import/";
    try {
      for (GraphData graph : graphs) {
        generateCsv.writeGraphDataToCsvFiles(graph);
      }
    } finally {
      for (CsvFile csvFile : data.fileMap.values()) {
        csvFile.closeFile();
      }
    }
  }

  private List<String> readFile(String name) throws IOException {
    return Files.readAllLines(
        baseFolder.resolve("import").resolve("test-" + name), StandardCharsets.UTF_8);
  }

  private static GraphData graph(GraphNodeData... nodes) {
    GraphData graph = new GraphData();
    graph.setSourcePipelineName("p");
    graph.setSourceTransformName("t");
    graph.getNodes().addAll(List.of(nodes));
    return graph;
  }

  private static GraphNodeData person(String id, GraphPropertyData... properties) {
    GraphNodeData node =
        new GraphNodeData(
            id, new ArrayList<>(List.of("Person")), new ArrayList<>(List.of(properties)));
    node.setPropertySetId("Person");
    return node;
  }

  private static GraphRelationshipData knows(
      String source, String target, GraphPropertyData... properties) {
    GraphRelationshipData relationship =
        new GraphRelationshipData(
            source + " -> " + target,
            "KNOWS",
            new ArrayList<>(List.of(properties)),
            source,
            target);
    relationship.setPropertySetId("KNOWS");
    return relationship;
  }

  private static GraphPropertyData primary(String id, String value) {
    return new GraphPropertyData(id, value, GraphPropertyDataType.String, true);
  }

  private static GraphPropertyData property(String id, String value) {
    return new GraphPropertyData(id, value, GraphPropertyDataType.String, false);
  }
}
