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
 *
 */

package org.apache.hop.py4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.success.ActionSuccess;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PyHopTest {

  private MemoryMetadataProvider metadataProvider;
  private PyHop pyHop;

  @BeforeEach
  void setUp() throws Exception {
    PyHopTestEnvironment.init();
    metadataProvider = new MemoryMetadataProvider();
    pyHop = new PyHop();
    pyHop.initialize(new Variables(), metadataProvider, new LogChannel("pyhop-test"));
  }

  @Test
  void describeAvailableTransformPluginsListsTheTestTransform() {
    String plugins = pyHop.describeAvailableTransformPlugins();
    assertTrue(plugins.contains("PyHopTestTransform"), plugins);
  }

  @Test
  void describeAvailableActionPluginsListsSuccess() {
    String plugins = pyHop.describeAvailableActionPlugins();
    assertTrue(plugins.contains("SUCCESS"), plugins);
  }

  @Test
  void describeAvailableMetadataPluginsListsTheTestMetadata() {
    String plugins = pyHop.describeAvailableMetadataPlugins();
    assertTrue(plugins.contains("pyhop-test"), plugins);
  }

  @Test
  void newPipelineMetaIsEmptyAndNamed() {
    PipelineMeta pipelineMeta = pyHop.newPipelineMeta();
    assertNotNull(pipelineMeta);
    pipelineMeta.setName("pipeline1");
    assertEquals("pipeline1", pipelineMeta.getName());
  }

  @Test
  void newWorkflowMetaHasNoActions() {
    WorkflowMeta workflowMeta = pyHop.newWorkflowMeta();
    assertNotNull(workflowMeta);
    assertTrue(workflowMeta.getActions().isEmpty());
  }

  @Test
  void newTransformMetaCreatesTheNamedTransform() throws Exception {
    TransformMeta transformMeta = pyHop.newTransformMeta("t1", "PyHopTestTransform");
    assertEquals("t1", transformMeta.getName());
    assertTrue(transformMeta.getTransform() instanceof PyHopTestTransformMeta);
  }

  @Test
  void newTransformMetaWithUnknownPluginThrows() {
    // Message-content guards for the listed plugins belong with the #10251 fix (PR #10256):
    // on main the message still lists action plugins, so only the exception type is
    // asserted here until that PR merges.
    assertThrows(HopPluginException.class, () -> pyHop.newTransformMeta("t1", "NoSuchPlugin"));
  }

  // newActionMeta tests are intentionally absent: on main PyHop.newActionMeta always throws
  // NullPointerException (setName is called before setAction). They belong with that fix.

  @Test
  void newPipelineHopMetaConnectsFromTo() {
    TransformMeta from = new TransformMeta();
    from.setName("from");
    TransformMeta to = new TransformMeta();
    to.setName("to");
    PipelineHopMeta hop = pyHop.newPipelineHopMeta(from, to);
    assertSame(from, hop.getFromTransform());
    assertSame(to, hop.getToTransform());
  }

  @Test
  void newWorkflowHopMetaConnectsFromTo() {
    // ActionMeta.setName requires the action to be set first
    ActionMeta from = new ActionMeta(new ActionSuccess());
    from.setName("from");
    ActionMeta to = new ActionMeta(new ActionSuccess());
    to.setName("to");
    WorkflowHopMeta hop = pyHop.newWorkflowHopMeta(from, to);
    assertSame(from, hop.getFromAction());
    assertSame(to, hop.getToAction());
  }

  @Test
  void listMetadataKeysContainsTheTestKey() {
    assertTrue(Arrays.asList(pyHop.listMetadataKeys()).contains("pyhop-test"));
  }

  @Test
  void metadataCrudRoundTrip() throws Exception {
    IHopMetadata element = pyHop.newMetadataElement("pyhop-test");
    assertTrue(element instanceof PyHopTestMetadata);
    element.setName("test1");
    pyHop.saveMetadataElement(element);

    assertTrue(Arrays.asList(pyHop.listMetadataElements("pyhop-test")).contains("test1"));

    IHopMetadata loaded = pyHop.loadMetadataElement("pyhop-test", "test1");
    assertEquals("test1", loaded.getName());
  }

  @Test
  void metadataMethodsWithEmptyKeyThrow() {
    assertThrows(HopException.class, () -> pyHop.newMetadataElement(""));
    assertThrows(HopException.class, () -> pyHop.listMetadataElements(""));
    assertThrows(HopException.class, () -> pyHop.loadMetadataElement("", "test1"));
  }

  @Test
  void loadMetadataElementWithUnknownKeyThrows() {
    assertThrows(HopException.class, () -> pyHop.loadMetadataElement("no-such-key", "test1"));
  }

  @Test
  void loadMetadataElementWithEmptyNameThrows() {
    assertThrows(HopException.class, () -> pyHop.loadMetadataElement("pyhop-test", ""));
  }

  @Test
  void saveMetadataElementWithNullThrows() {
    assertThrows(HopException.class, () -> pyHop.saveMetadataElement(null));
  }

  @Test
  void newPipelineEngineWithEmptyRunConfigurationThrows() {
    PipelineMeta pipelineMeta = pyHop.newPipelineMeta();
    assertThrows(HopException.class, () -> pyHop.newPipelineEngine(pipelineMeta, "", "Basic"));
  }

  @Test
  void newPipelineEngineWithUnknownRunConfigurationThrows() {
    PipelineMeta pipelineMeta = pyHop.newPipelineMeta();
    HopException e =
        assertThrows(
            HopException.class,
            () -> pyHop.newPipelineEngine(pipelineMeta, "no-such-config", "Basic"));
    assertTrue(e.getMessage().contains("no-such-config"), e.getMessage());
  }

  @Test
  void newPipelineEngineWithLocalRunConfigurationCreatesAnEngine() throws Exception {
    PipelineRunConfiguration runConfiguration = new PipelineRunConfiguration();
    runConfiguration.setName("local");
    runConfiguration.setEngineRunConfiguration(new LocalPipelineRunConfiguration());
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);

    IPipelineEngine<PipelineMeta> engine =
        pyHop.newPipelineEngine(pyHop.newPipelineMeta(), "local", "Basic");

    assertNotNull(engine);
  }

  @Test
  void newWorkflowEngineWithUnknownRunConfigurationThrows() {
    WorkflowMeta workflowMeta = pyHop.newWorkflowMeta();
    assertThrows(
        HopException.class, () -> pyHop.newWorkflowEngine(workflowMeta, "no-such-config", "Basic"));
  }

  // stopServer tests live in PyHopStopServerTest on the #10252 branch (PR #10254): the
  // full-queue guard there exercises the offer() change, which is not on main yet.

  @Test
  void newTransformObjectWithNullArgumentsThrows() {
    assertThrows(HopPluginException.class, () -> pyHop.newTransformObject(null, "some.Class"));
    assertThrows(
        HopPluginException.class,
        () -> pyHop.newTransformObject(new PyHopTestTransformMeta(), null));
  }

  @Test
  void newTransformObjectWithUnknownClassThrows() throws Exception {
    TransformMeta transformMeta = pyHop.newTransformMeta("t1", "PyHopTestTransform");
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                pyHop.newTransformObject(
                    transformMeta.getTransform(), "org.apache.hop.py4j.NoSuchClass"));
    assertTrue(e.getMessage().contains("NoSuchClass"), e.getMessage());
  }

  @Test
  void newTransformObjectInstantiatesAClassFromThePluginClasspath() throws Exception {
    TransformMeta transformMeta = pyHop.newTransformMeta("t1", "PyHopTestTransform");
    Object field =
        pyHop.newTransformObject(
            transformMeta.getTransform(), "org.apache.hop.py4j.PyHopTestField");
    assertTrue(field instanceof PyHopTestField);
  }
}
