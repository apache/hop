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

package org.apache.hop.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.lineage.metadata.FakeLineageSink;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.plugin.LineageSinkPlugin;
import org.apache.hop.lineage.plugin.LineageSinkPluginType;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.actions.publishlineage.ActionPublishLineage;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Publishing a folder of pipelines and workflows to a lineage sink without running them. */
class LineagePublisherTest {

  @TempDir Path folder;

  private MemoryMetadataProvider metadata;
  private IVariables variables;

  @BeforeAll
  static void registerTheFakeSinks() throws Exception {
    HopClientEnvironment.init();
    HopLogStore.init();
    PluginRegistry.addPluginType(LineageSinkPluginType.getInstance());
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        FakeLineageSink.class.getName(), LineageSinkPluginType.class, LineageSinkPlugin.class);
    registry.registerPluginClass(
        FakeDefinitionsSink.class.getName(), LineageSinkPluginType.class, LineageSinkPlugin.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    metadata = new MemoryMetadataProvider();
    metadata
        .getSerializer(LineageSink.class)
        .save(FakeDefinitionsSink.definitionsSink("catalog", "http://catalog:5000"));
    metadata
        .getSerializer(LineageSink.class)
        .save(FakeLineageSink.named("runs only", "http://runs:5000"));
    variables = new Variables();
    variables.setVariable("CATALOG", "catalog");
    FakeDefinitionsSink.last = null;

    Files.createDirectories(folder.resolve("sales"));
    PipelineMeta pipeline = new PipelineMeta();
    pipeline.setName("orders");
    write(folder.resolve("sales/orders.hpl"), pipeline.getXml(variables));
    WorkflowMeta workflow = new WorkflowMeta();
    workflow.setName("nightly");
    write(folder.resolve("nightly.hwf"), workflow.getXml(variables));
    // Not pipelines of the project: its metadata, and a hidden folder
    Files.createDirectories(folder.resolve("metadata"));
    write(folder.resolve("metadata/kept-out.hpl"), pipeline.getXml(variables));
    Files.createDirectories(folder.resolve(".git"));
    write(folder.resolve(".git/kept-out.hpl"), pipeline.getXml(variables));
  }

  private static void write(Path file, String xml) throws Exception {
    Files.writeString(file, XmlHandler.getXmlHeader() + xml);
  }

  private LineagePublisher publisher() {
    return new LineagePublisher(variables, metadata, new LogChannel("test"));
  }

  @Test
  void eachPipelineAndWorkflowIsPublishedAsADefinition() throws Exception {
    LineagePublisher.Result result = publisher().publish("${CATALOG}", folder.toString());

    assertEquals(1, result.pipelines());
    assertEquals(1, result.workflows());
    assertEquals(List.of(), result.unreadable());
    assertTrue(result.isSuccess(), result.toString());
    FakeDefinitionsSink sink = FakeDefinitionsSink.last;
    assertNotNull(sink);
    assertTrue(sink.isDefinitionsOnly());
    assertEquals("http://catalog:5000", sink.getUrl());
    assertTrue(sink.isShutdown());
    List<String> published = new ArrayList<>();
    for (LineageEvent event : sink.getEvents()) {
      assertEquals(
          "true", event.getContext().getAttributes().get(LineageDefinitions.ATTR_DEFINITION));
      String name = event.getContext().getPipelineName();
      String subject = name != null ? name : event.getContext().getWorkflowName();
      if (!published.contains(subject)) {
        published.add(subject);
      }
    }
    // In the order of the files: nightly.hwf, then sales/orders.hpl
    assertEquals(List.of("nightly", "orders"), published);
  }

  @Test
  void aFileThatCantBeReadIsSkippedAndNamed() throws Exception {
    Files.writeString(folder.resolve("broken.hpl"), "not a pipeline");

    LineagePublisher.Result result = publisher().publish("catalog", folder.toString());

    assertEquals(1, result.pipelines());
    assertEquals(1, result.unreadable().size());
    assertTrue(result.unreadable().get(0).endsWith("broken.hpl"), result.unreadable().toString());
    assertFalse(result.isSuccess());
  }

  @Test
  void aSinkThatWouldRecordTheMadeUpRunsIsRefused() {
    HopException e =
        assertThrows(HopException.class, () -> publisher().publish("runs only", folder.toString()));

    assertTrue(e.getMessage().contains("can't publish"), e.getMessage());
  }

  @Test
  void anUnknownSinkOrFolderFails() {
    assertThrows(HopException.class, () -> publisher().publish("gone", folder.toString()));
    assertThrows(HopException.class, () -> publisher().publish("", folder.toString()));
    assertThrows(
        HopException.class,
        () -> publisher().publish("catalog", folder.resolve("no-such-folder").toString()));
  }

  @Test
  void theActionPublishesAndFailsWithoutAUsableSink() {
    ActionPublishLineage action = new ActionPublishLineage("Publish");
    action.setMetadataProvider(metadata);
    action.setFolder(folder.toString());
    action.setSinkName("catalog");

    Result published = action.execute(new Result(), 0);

    assertTrue(published.getResult());
    assertEquals(0, published.getNrErrors());
    assertFalse(FakeDefinitionsSink.last.getEvents().isEmpty());

    action.setSinkName("runs only");
    Result refused = action.execute(new Result(), 0);

    assertFalse(refused.getResult());
    assertEquals(1, refused.getNrErrors());
  }
}
