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

package org.apache.hop.relate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.IExecutionFinishedListener;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** How long the stores stay open, and the pipeline or workflow which keeps them open. */
class RelateStoresTest {

  @BeforeAll
  static void setUp() throws HopException {
    RelateTestSupport.assumeRelate();
  }

  /** A pipeline with the listeners registered on it, which finishes when the test says so. */
  @SuppressWarnings("unchecked")
  private static IPipelineEngine<PipelineMeta> pipeline(
      List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>> listeners) {
    IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    doAnswer(
            invocation -> {
              listeners.add(invocation.getArgument(0));
              return null;
            })
        .when(pipeline)
        .addExecutionFinishedListener(any());
    return pipeline;
  }

  private static ITransform transformOf(IPipelineEngine<PipelineMeta> pipeline) {
    ITransform transform = mock(ITransform.class);
    when(transform.getPipeline()).thenReturn(pipeline);
    Variables variables = new Variables();
    when(transform.resolve(anyString()))
        .thenAnswer(invocation -> variables.resolve((String) invocation.getArgument(0)));
    return transform;
  }

  /**
   * An in-memory store survives the transform which wrote it, for the next transform of the same
   * pipeline, and is dropped when the pipeline finishes.
   */
  @Test
  void anInMemoryStoreLivesUntilThePipelineFinishes() throws Exception {
    List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>> listeners = new ArrayList<>();
    IPipelineEngine<PipelineMeta> pipeline = pipeline(listeners);
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    String key = "memory:" + name;

    try (IGraphConnection writer = database.connect(null, transformOf(pipeline), name)) {
      writer.execute("CREATE (:Written)", Map.of());
    }
    assertTrue(RelateStores.isOpen(key), "Kept open for the rest of the pipeline");
    try (IGraphConnection reader = database.connect(null, transformOf(pipeline), name)) {
      assertEquals(1, RelateTestSupport.count(reader, "MATCH (n:Written) RETURN count(n)"));
    }
    // The pipeline is registered once, however many transforms connect
    assertEquals(1, listeners.size());

    listeners.get(0).finished(pipeline);
    assertFalse(RelateStores.isOpen(key));
    try (IGraphConnection after =
        database.connect(null, Variables.getADefaultVariableSpace(), name)) {
      assertEquals(0, RelateTestSupport.count(after, "MATCH (n) RETURN count(n)"));
    }
  }

  /** A pipeline finishing while a connection is still open leaves the store to that connection. */
  @Test
  void openConnectionsKeepTheStoreAfterThePipeline() throws Exception {
    List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>> listeners = new ArrayList<>();
    IPipelineEngine<PipelineMeta> pipeline = pipeline(listeners);
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection connection = database.connect(null, transformOf(pipeline), name)) {
      connection.execute("CREATE (:Still)", Map.of());
      listeners.get(0).finished(pipeline);
      assertTrue(RelateStores.isOpen("memory:" + name));
      assertEquals(1, RelateTestSupport.count(connection, "MATCH (n:Still) RETURN count(n)"));
    }
    assertFalse(RelateStores.isOpen("memory:" + name));
  }

  /** Two pipelines of the same workflow share the store, kept until the workflow finishes. */
  @Test
  @SuppressWarnings("unchecked")
  void pipelinesOfAWorkflowShareTheStore() throws Exception {
    List<IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>>> listeners = new ArrayList<>();
    IWorkflowEngine<WorkflowMeta> workflow = mock(IWorkflowEngine.class);
    doAnswer(
            invocation -> {
              listeners.add(invocation.getArgument(0));
              return null;
            })
        .when(workflow)
        .addExecutionFinishedListener(any());
    IPipelineEngine<PipelineMeta> first = mock(IPipelineEngine.class);
    when(first.getParentWorkflow()).thenReturn(workflow);
    IPipelineEngine<PipelineMeta> second = mock(IPipelineEngine.class);
    when(second.getParentWorkflow()).thenReturn(workflow);

    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection writer = database.connect(null, transformOf(first), name)) {
      writer.execute("CREATE (:FromFirst)", Map.of());
    }
    try (IGraphConnection reader = database.connect(null, transformOf(second), name)) {
      assertEquals(1, RelateTestSupport.count(reader, "MATCH (n:FromFirst) RETURN count(n)"));
    }
    verify(first, times(0)).addExecutionFinishedListener(any());
    assertEquals(1, listeners.size());
    listeners.get(0).finished(workflow);
    assertFalse(RelateStores.isOpen("memory:" + name));
  }

  /** File stores are on disk: they close with their last connection, whatever runs them. */
  @Test
  void fileStoresCloseWithTheirLastConnection() throws Exception {
    List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>> listeners = new ArrayList<>();
    IPipelineEngine<PipelineMeta> pipeline = pipeline(listeners);
    RelateGraphDatabase database = new RelateGraphDatabase();
    java.nio.file.Path folder = java.nio.file.Files.createTempDirectory("relate-stores");
    database.setLocation(folder.resolve("file.rl").toString());
    try (IGraphConnection connection = database.connect(null, transformOf(pipeline), "file")) {
      connection.execute("CREATE (:OnDisk)", Map.of());
    }
    assertEquals(0, listeners.size());
    assertFalse(
        RelateStores.isOpen(
            database.getStoreLocation(Variables.getADefaultVariableSpace(), "file").key()));
  }

  @Test
  @SuppressWarnings("unchecked")
  void theTopLevelEngine() {
    IWorkflowEngine<WorkflowMeta> root = mock(IWorkflowEngine.class);
    IPipelineEngine<PipelineMeta> pipelineInRoot = mock(IPipelineEngine.class);
    when(pipelineInRoot.getParentWorkflow()).thenReturn(root);
    IWorkflowEngine<WorkflowMeta> childWorkflow = mock(IWorkflowEngine.class);
    when(childWorkflow.getParentPipeline()).thenReturn(pipelineInRoot);
    IPipelineEngine<PipelineMeta> mapping = mock(IPipelineEngine.class);
    when(mapping.getParentPipeline()).thenReturn(mock(IPipelineEngine.class));
    IPipelineEngine<PipelineMeta> deepest = mock(IPipelineEngine.class);
    when(deepest.getParentWorkflow()).thenReturn(childWorkflow);

    // A transform of a pipeline, run by a workflow, run by a pipeline in the root workflow
    assertSame(root, RelateStores.getTopLevelEngine(transformOf(deepest)));
    // An action of a workflow, run by a pipeline in the root workflow
    IAction action = mock(IAction.class);
    when(action.getParentWorkflow()).thenReturn(childWorkflow);
    assertSame(root, RelateStores.getTopLevelEngine(action));
    // The engines themselves
    assertSame(root, RelateStores.getTopLevelEngine(childWorkflow));
    assertSame(root, RelateStores.getTopLevelEngine(root));
    assertSame(mapping.getParentPipeline(), RelateStores.getTopLevelEngine(transformOf(mapping)));
    // Anything else: the GUI, a test, a metadata editor
    assertNull(RelateStores.getTopLevelEngine(Variables.getADefaultVariableSpace()));
    assertNull(RelateStores.getTopLevelEngine(null));
  }
}
