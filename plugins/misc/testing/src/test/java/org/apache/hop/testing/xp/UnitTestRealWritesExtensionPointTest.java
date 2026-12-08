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

package org.apache.hop.testing.xp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputMeta;
import org.apache.hop.testing.PipelineTweak;
import org.apache.hop.testing.PipelineUnitTest;
import org.apache.hop.testing.PipelineUnitTestDatabaseReplacement;
import org.apache.hop.testing.PipelineUnitTestTweak;
import org.apache.hop.testing.transforms.datasetoutput.DataSetOutputMeta;
import org.apache.hop.testing.util.DataSetConst;
import org.apache.hop.testing.util.UnitTestRealWrites;
import org.apache.hop.testing.util.UnitTestRealWritesException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The transforms that write for real, found on the pipeline a unit test runs, and the strict option
 * that refuses to run while one is left.
 */
class UnitTestRealWritesExtensionPointTest {

  private MemoryMetadataProvider provider;
  private PipelineMeta pipelineMeta;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    provider = new MemoryMetadataProvider();
    provider
        .getSerializer(DatabaseMeta.class)
        .save(new DatabaseMeta("prod-db", "H2", "Native", "localhost", "mem:prod", "", "sa", ""));
    provider
        .getSerializer(DatabaseMeta.class)
        .save(new DatabaseMeta("test-db", "H2", "Native", "localhost", "mem:test", "", "sa", ""));
    TableOutputMeta tableOutput = new TableOutputMeta();
    tableOutput.setConnection("prod-db");
    tableOutput.setTableName("sales");
    pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load-sales");
    pipelineMeta.setMetadataProvider(provider);
    pipelineMeta.addTransform(new TransformMeta("TableOutput", "Load sales", tableOutput));
    pipelineMeta.addTransform(
        new TransformMeta("DataSetOutput", "Write the data set", new DataSetOutputMeta()));
  }

  private static List<String> names(List<UnitTestRealWrites.RealWrite> realWrites) {
    return realWrites.stream().map(UnitTestRealWrites.RealWrite::transformName).toList();
  }

  private List<UnitTestRealWrites.RealWrite> findOnTestPipeline(PipelineUnitTest unitTest)
      throws Exception {
    IVariables variables = new Variables();
    PipelineMetaModifier modifier = new PipelineMetaModifier(variables, pipelineMeta, unitTest);
    PipelineMeta testPipeline = modifier.getTestPipeline(LogChannel.GENERAL, variables, provider);
    return UnitTestRealWrites.find(testPipeline, modifier.getReplacementConnections(), variables);
  }

  @Test
  void writersTheTestLeavesInPlaceWriteForReal() throws Exception {
    List<UnitTestRealWrites.RealWrite> realWrites = findOnTestPipeline(new PipelineUnitTest());

    assertEquals(List.of("Load sales", "Write the data set"), names(realWrites));
    assertTrue(
        realWrites.get(0).datasets().stream().anyMatch(d -> d.toLowerCase().contains("sales")),
        realWrites.toString());
  }

  @Test
  void aReplacedConnectionAndABypassedTransformDoNotWriteForReal() throws Exception {
    PipelineUnitTest unitTest = new PipelineUnitTest();
    unitTest
        .getDatabaseReplacements()
        .add(new PipelineUnitTestDatabaseReplacement("prod-db", "test-db"));
    unitTest
        .getTweaks()
        .add(new PipelineUnitTestTweak(PipelineTweak.BYPASS_TRANSFORM, "Write the data set"));

    assertTrue(findOnTestPipeline(unitTest).isEmpty());
  }

  /**
   * A run of the unit test, as Hop GUI, hop test and the Run pipeline unit tests action start it.
   */
  private LocalPipelineEngine unitTestRun(PipelineUnitTest unitTest, Map<String, Object> data)
      throws Exception {
    provider.getSerializer(PipelineUnitTest.class).save(unitTest);
    LocalPipelineEngine pipeline = mock(LocalPipelineEngine.class);
    when(pipeline.getPipelineMeta()).thenReturn(pipelineMeta);
    when(pipeline.getMetadataProvider()).thenReturn(provider);
    when(pipeline.getVariable(DataSetConst.VAR_UNIT_TEST_NAME)).thenReturn(unitTest.getName());
    when(pipeline.getExtensionDataMap()).thenReturn(data);
    when(pipeline.resolve(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    return pipeline;
  }

  private static IVariables runUnitTest() {
    IVariables variables = new Variables();
    variables.setVariable(DataSetConst.VAR_RUN_UNIT_TEST, "Y");
    return variables;
  }

  @Test
  void aStrictUnitTestRefusesToRunWhileATransformWritesForReal() throws Exception {
    PipelineUnitTest unitTest = new PipelineUnitTest();
    unitTest.setName("strict");
    unitTest.setStrict(true);
    Map<String, Object> data = new HashMap<>();
    LocalPipelineEngine pipeline = unitTestRun(unitTest, data);

    UnitTestRealWritesException refusal =
        assertThrows(
            UnitTestRealWritesException.class,
            () ->
                new ChangePipelineMetaPriorToExecutionExtensionPoint()
                    .callExtensionPoint(LogChannel.GENERAL, runUnitTest(), pipeline));

    assertEquals(List.of("Load sales", "Write the data set"), names(refusal.getRealWrites()));
    assertTrue(refusal.getMessage().contains("'strict' is strict"), refusal.getMessage());
    assertEquals(
        refusal.getRealWrites(), UnitTestRealWritesException.realWritesIn(new Exception(refusal)));
  }

  @Test
  void aUnitTestThatIsNotStrictRunsAndKeepsTheTransformsThatWriteForReal() throws Exception {
    PipelineUnitTest unitTest = new PipelineUnitTest();
    unitTest.setName("lenient");
    Map<String, Object> data = new HashMap<>();
    LocalPipelineEngine pipeline = unitTestRun(unitTest, data);

    new ChangePipelineMetaPriorToExecutionExtensionPoint()
        .callExtensionPoint(LogChannel.GENERAL, runUnitTest(), pipeline);

    @SuppressWarnings("unchecked")
    List<UnitTestRealWrites.RealWrite> realWrites =
        (List<UnitTestRealWrites.RealWrite>) data.get(DataSetConst.UNIT_TEST_REAL_WRITES);
    assertEquals(List.of("Load sales", "Write the data set"), names(realWrites));
  }
}
