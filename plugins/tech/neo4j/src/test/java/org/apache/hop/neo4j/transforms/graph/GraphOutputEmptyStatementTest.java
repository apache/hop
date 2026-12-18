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

package org.apache.hop.neo4j.transforms.graph;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.CypherGraphDialect;
import org.apache.hop.core.graph.GraphDatabaseMeta;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.neo4j.model.GraphModel;
import org.apache.hop.neo4j.model.GraphNode;
import org.apache.hop.neo4j.model.GraphProperty;
import org.apache.hop.neo4j.model.GraphPropertyType;
import org.apache.hop.neo4j.model.GraphRelationship;
import org.apache.hop.neo4j.shared.FakeGraphDatabase;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class GraphOutputEmptyStatementTest {

  private TransformMockHelper<GraphOutputMeta, GraphOutputData> helper;

  @BeforeAll
  static void beforeAll() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>("Graph output", GraphOutputMeta.class, GraphOutputData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  private static GraphModel socialNetworkModel() {
    GraphNode person =
        new GraphNode(
            "Person",
            null,
            new ArrayList<>(List.of("Person")),
            new ArrayList<>(
                List.of(
                    new GraphProperty(
                        "id", null, GraphPropertyType.Integer, true, false, false, false),
                    new GraphProperty(
                        "name", null, GraphPropertyType.String, false, false, false, false))));
    GraphNode company =
        new GraphNode(
            "Company",
            null,
            new ArrayList<>(List.of("Company")),
            new ArrayList<>(
                List.of(
                    new GraphProperty(
                        "code", null, GraphPropertyType.String, true, false, false, false),
                    new GraphProperty(
                        "name", null, GraphPropertyType.String, false, false, false, false))));
    GraphRelationship worksAt =
        new GraphRelationship("WORKS_AT", null, "WORKS_AT", new ArrayList<>(), "Person", "Company");
    return new GraphModel(
        "social-network",
        null,
        new ArrayList<>(List.of(person, company)),
        new ArrayList<>(List.of(worksAt)));
  }

  private static GraphModel singleNodeModel() {
    GraphNode person =
        new GraphNode(
            "Person",
            null,
            new ArrayList<>(List.of("Person")),
            new ArrayList<>(
                List.of(
                    new GraphProperty(
                        "id", null, GraphPropertyType.Integer, true, false, false, false),
                    new GraphProperty(
                        "name", null, GraphPropertyType.String, false, false, false, false))));
    return new GraphModel("single-node", null, new ArrayList<>(List.of(person)), new ArrayList<>());
  }

  private static RowMeta socialNetworkRowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("person_id"));
    rowMeta.addValueMeta(new ValueMetaString("person_name"));
    rowMeta.addValueMeta(new ValueMetaString("company_code"));
    rowMeta.addValueMeta(new ValueMetaString("company_name"));
    return rowMeta;
  }

  private static List<FieldModelMapping> socialNetworkMappings() {
    return new ArrayList<>(
        List.of(
            node("person_id", "Person", "id"),
            node("person_name", "Person", "name"),
            node("company_code", "Company", "code"),
            node("company_name", "Company", "name")));
  }

  private static FieldModelMapping node(String field, String node, String property) {
    return new FieldModelMapping(field, ModelTargetType.Node, node, property, ModelTargetHint.None);
  }

  private RunResult runGraphOutput(
      GraphModel model,
      List<FieldModelMapping> mappings,
      RowMeta rowMeta,
      String batchSize,
      boolean outOfOrderAllowed,
      Object[]... rows)
      throws Exception {
    FakeGraphDatabase database = new FakeGraphDatabase(CypherGraphDialect.DEFAULT, null);
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    metadataProvider
        .getSerializer(GraphDatabaseMeta.class)
        .save(new GraphDatabaseMeta("demo", database));
    metadataProvider.getSerializer(GraphModel.class).save(model);

    GraphOutputMeta meta = new GraphOutputMeta();
    meta.setConnectionName("demo");
    meta.setModel(model.getName());
    meta.setBatchSize(batchSize);
    meta.setOutOfOrderAllowed(outOfOrderAllowed);
    meta.setFieldModelMappings(mappings);

    GraphOutputData data = new GraphOutputData();
    GraphOutput graphOutput =
        new GraphOutput(helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline);
    graphOutput.setMetadataProvider(metadataProvider);

    BlockingRowSet input = new BlockingRowSet(Math.max(16, rows.length + 1));
    for (Object[] row : rows) {
      input.putRow(rowMeta, row);
    }
    input.setDone();
    graphOutput.setInputRowSets(new ArrayList<>(List.of(input)));

    BlockingRowSet output = new BlockingRowSet(Math.max(16, rows.length + 1));
    graphOutput.setOutputRowSets(new ArrayList<>(List.of(output)));

    assertTrue(graphOutput.init());
    while (graphOutput.processRow()) {
      // process all rows until done
    }
    graphOutput.dispose();

    List<Object[]> outputRows = new ArrayList<>();
    Object[] out;
    while ((out = output.getRowImmediate()) != null) {
      outputRows.add(out);
    }
    return new RunResult(database, graphOutput, outputRows);
  }

  private record RunResult(
      FakeGraphDatabase database, GraphOutput transform, List<Object[]> outputRows) {}

  @ParameterizedTest
  @CsvSource({"1, false", "1, true", "10, true", "10, false"})
  void skipsRowsWhenEveryKeyIsNull(String batchSize, boolean outOfOrderAllowed) throws Exception {
    RunResult result =
        runGraphOutput(
            socialNetworkModel(),
            socialNetworkMappings(),
            socialNetworkRowMeta(),
            batchSize,
            outOfOrderAllowed,
            new Object[] {null, null, null, null},
            new Object[] {null, null, null, null},
            new Object[] {null, "Alice", null, "Acme"});

    assertEquals(0, result.transform().getErrors());
    assertEquals(List.of(), result.database().executed);
    assertEquals(0, result.database().transactionsStarted);
    assertEquals(0, result.transform().getLinesOutput());
    assertEquals(3, result.outputRows().size());
  }

  @ParameterizedTest
  @CsvSource({"1, false", "2, true", "2, false", "10, true", "10, false"})
  void skipsOnlyNullKeyRowsWhenMixedWithValidAndPartialKeyRows(
      String batchSize, boolean outOfOrderAllowed) throws Exception {
    RunResult result =
        runGraphOutput(
            socialNetworkModel(),
            socialNetworkMappings(),
            socialNetworkRowMeta(),
            batchSize,
            outOfOrderAllowed,
            new Object[] {null, null, null, null},
            new Object[] {1L, "Alice", "ACME", "Acme"},
            new Object[] {null, "Ignored", null, null},
            new Object[] {null, null, null, null},
            new Object[] {null, null, "BETA", "Beta"},
            new Object[] {null, null, null, null});

    assertEquals(0, result.transform().getErrors());
    assertEquals(2, result.database().executed.size(), String.valueOf(result.database().executed));
    assertTrue(
        result.database().executed.stream()
            .anyMatch(s -> s.contains("MERGE") && s.contains("WORKS_AT")),
        String.valueOf(result.database().executed));
    assertTrue(
        result.database().executed.stream()
            .anyMatch(s -> s.contains("MERGE") && s.contains(":Company") && !s.contains(":Person")),
        String.valueOf(result.database().executed));
    assertEquals(6, result.outputRows().size());

    if (outOfOrderAllowed) {
      int totalUnwindRows = 0;
      for (Map<String, Object> params : result.database().executedParameters) {
        totalUnwindRows += ((List<?>) params.get("props")).size();
      }
      assertEquals(2, totalUnwindRows);
      assertEquals(2, result.transform().getLinesOutput());
    } else if (Integer.parseInt(batchSize) > 1) {
      assertEquals(1, result.database().transactionsStarted);
      assertEquals(1, result.database().transactionsCommitted);
      assertEquals(2, result.transform().getLinesOutput());
    }
  }

  @ParameterizedTest
  @CsvSource({"1, false", "10, true"})
  void skipsNullKeyRowsWithoutRelationships(String batchSize, boolean outOfOrderAllowed)
      throws Exception {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("person_id"));
    rowMeta.addValueMeta(new ValueMetaString("person_name"));
    List<FieldModelMapping> mappings =
        new ArrayList<>(
            List.of(node("person_id", "Person", "id"), node("person_name", "Person", "name")));

    RunResult result =
        runGraphOutput(
            singleNodeModel(),
            mappings,
            rowMeta,
            batchSize,
            outOfOrderAllowed,
            new Object[] {null, null},
            new Object[] {null, "Alice"});

    assertEquals(0, result.transform().getErrors());
    assertEquals(List.of(), result.database().executed);
    assertEquals(2, result.outputRows().size());
  }
}
