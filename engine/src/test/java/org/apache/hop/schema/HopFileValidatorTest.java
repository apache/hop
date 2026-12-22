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

package org.apache.hop.schema;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.schema.HopXmlSchemaValidator.Check;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class HopFileValidatorTest {

  private MemoryMetadataProvider metadataProvider;

  @BeforeEach
  void registerTestPlugins() throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        OwnXmlTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ConnectionTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ReferenceTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    metadataProvider = new MemoryMetadataProvider();
  }

  private static String pipeline() throws HopException {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    TransformMeta out = new TransformMeta("Dummy", "out", new DummyMeta());
    pipelineMeta.addTransform(read);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, out));
    return XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables());
  }

  private static String pipeline(String pluginId, ITransformMeta meta) throws HopException {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("one");
    pipelineMeta.addTransform(new TransformMeta(pluginId, "only", meta));
    return XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables());
  }

  private static String workflow() throws HopException {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    return XmlHandler.getXmlHeader() + workflowMeta.getXml(new Variables());
  }

  private List<Finding> validate(String xml) throws HopException {
    return validate(xml, metadataProvider);
  }

  private static List<Finding> validate(String xml, IHopMetadataProvider provider)
      throws HopException {
    return new HopFileValidator(new Variables(), provider).validate(xml.getBytes(UTF_8), null);
  }

  /** The line of the n-th occurrence of a text, from 1. */
  private static int lineOf(String xml, String text, int occurrence) {
    int index = -1;
    for (int i = 0; i < occurrence; i++) {
      index = xml.indexOf(text, index + 1);
    }
    return (int) xml.substring(0, index).chars().filter(c -> c == '\n').count() + 1;
  }

  @Test
  void whatHopWritesHasNoFindings() throws Exception {
    assertEquals(List.of(), validate(pipeline()));
    assertEquals(List.of(), validate(workflow()));
  }

  @Test
  void aSettingGivenTwiceIsReportedWhereHopLeavesItOut() throws Exception {
    String xml =
        pipeline()
            .replaceFirst(
                "<distribute>(\\w)</distribute>",
                "<distribute>$1</distribute>\n<distribute>N</distribute>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    Finding finding = findings.get(0);
    assertEquals(Severity.ERROR, finding.severity());
    assertEquals(Check.ROUND_TRIP, finding.check());
    assertEquals("transform 'read' (Dummy)", finding.part());
    assertEquals(lineOf(xml, "<distribute>", 2), finding.line());
    assertTrue(finding.message().contains("more than once"), finding.message());
  }

  @Test
  void aMisspelledSettingIsOnlyReportedByTheSchema() throws Exception {
    String xml =
        pipeline().replaceFirst("<distribute>(\\w)</distribute>", "<distributes>$1</distributes>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Check.SCHEMA, findings.get(0).check());
  }

  @Test
  void aSettingTwiceInAnActionIsReported() throws Exception {
    String xml =
        workflow()
            .replaceFirst(
                "<parallel>(\\w)</parallel>", "<parallel>$1</parallel>\n<parallel>Y</parallel>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Check.ROUND_TRIP, findings.get(0).check());
    assertTrue(findings.get(0).part().startsWith("action '"), findings.get(0).part());
    assertEquals(lineOf(xml, "<parallel>", 2), findings.get(0).line());
  }

  @Test
  void whatAPluginThatWritesItsOwnXmlDoesNotReadIsReported() throws Exception {
    OwnXmlTransformMeta own = new OwnXmlTransformMeta();
    own.setUrl("https://hop.apache.org");
    String xml =
        pipeline(OwnXmlTransformMeta.ID, own)
            .replace(
                "<url>https://hop.apache.org</url>",
                "<url>https://hop.apache.org</url>\n<timeout>30</timeout>\n<empty/>");

    List<Finding> findings = validate(xml);

    // The schema of the plugin is open; only the round trip sees the setting it doesn't read. The
    // empty element loses nothing.
    assertEquals(1, findings.size(), findings.toString());
    Finding finding = findings.get(0);
    assertEquals(Check.ROUND_TRIP, finding.check());
    assertEquals(lineOf(xml, "<timeout>", 1), finding.line());
    assertTrue(finding.message().contains("<timeout>"), finding.message());
  }

  @Test
  void aConnectionThatDoesNotExistIsReported() throws Exception {
    ConnectionTransformMeta meta = new ConnectionTransformMeta();
    meta.setConnection("warehouse");
    meta.setSql("SELECT 1");
    String xml = pipeline(ConnectionTransformMeta.ID, meta);

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    Finding finding = findings.get(0);
    // As Verify reports it: a warning, since the connection may be defined where the file runs
    assertEquals(Check.REFERENCES, finding.check());
    assertEquals(Severity.WARNING, finding.severity());
    assertEquals("transform 'only' (" + ConnectionTransformMeta.ID + ")", finding.part());
    assertEquals(lineOf(xml, "<transform>", 1), finding.line());
    assertTrue(finding.message().contains("warehouse"), finding.message());

    DatabaseMeta warehouse = new DatabaseMeta();
    warehouse.setName("warehouse");
    metadataProvider.getSerializer(DatabaseMeta.class).save(warehouse);
    assertEquals(List.of(), validate(xml));
  }

  @Test
  void aReferenceToAnObjectThatDoesNotExistIsLeftOutWhenHopSaves() throws Exception {
    ReferenceTransformMeta meta = new ReferenceTransformMeta();
    DatabaseMeta warehouse = new DatabaseMeta();
    warehouse.setName("warehouse");
    meta.setDatabase(warehouse);
    String xml = pipeline(ReferenceTransformMeta.ID, meta);
    assertTrue(xml.contains("<database>warehouse</database>"), xml);

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Check.ROUND_TRIP, findings.get(0).check());
    assertEquals(Severity.ERROR, findings.get(0).severity());
    assertEquals(lineOf(xml, "<database>", 1), findings.get(0).line());

    metadataProvider.getSerializer(DatabaseMeta.class).save(warehouse);
    assertEquals(List.of(), validate(xml));
  }

  @Test
  void withoutMetadataReferencesAreNotChecked() throws Exception {
    ConnectionTransformMeta meta = new ConnectionTransformMeta();
    meta.setConnection("warehouse");
    assertEquals(List.of(), validate(pipeline(ConnectionTransformMeta.ID, meta), null));
  }

  @Test
  void theContentOfATransformWhosePluginIsMissingIsNotCompared() throws Exception {
    String xml =
        pipeline()
            .replaceFirst("<type>Dummy</type>", "<type>NotInstalled</type>")
            .replaceFirst(
                "<distribute>(\\w)</distribute>",
                "<distribute>$1</distribute>\n<distribute>N</distribute>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Severity.WARNING, findings.get(0).severity());
    assertEquals(Check.SCHEMA, findings.get(0).check());
  }

  @Test
  void aHopHopDropsIsOnlyReportedOnceAndTheOthersStayPaired() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("hops");
    TransformMeta a = new TransformMeta("Dummy", "a", new DummyMeta());
    TransformMeta b = new TransformMeta("Dummy", "b", new DummyMeta());
    TransformMeta c = new TransformMeta("Dummy", "c", new DummyMeta());
    pipelineMeta.addTransform(a);
    pipelineMeta.addTransform(b);
    pipelineMeta.addTransform(c);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(a, b));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(b, c));
    String xml =
        (XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables()))
            .replaceFirst("<to>b</to>", "<to>gone</to>");

    List<Finding> findings = validate(xml);

    // The schema names the transform that isn't there; the hop after it is still Hop's
    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Check.SCHEMA, findings.get(0).check());
    assertEquals(lineOf(xml, "<to>gone</to>", 1), findings.get(0).line());
  }

  @Test
  void aFieldHopLeavesOutOfAListIsReported() throws Exception {
    OwnXmlTransformMeta own = new OwnXmlTransformMeta();
    own.setUrl("https://hop.apache.org");
    String xml =
        pipeline(OwnXmlTransformMeta.ID, own)
            .replace(
                "<url>https://hop.apache.org</url>",
                "<url>https://hop.apache.org</url>\n<url>https://example.com</url>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(lineOf(xml, "<url>https://example.com", 1), findings.get(0).line());
    assertTrue(findings.get(0).message().contains("more than once"), findings.get(0).message());
  }

  @Test
  void aSettingGivenTwiceWithTheSameValueLosesNothing() throws Exception {
    String xml =
        pipeline()
            .replaceFirst(
                "<distribute>(\\w)</distribute>",
                "<distribute>$1</distribute>\n<distribute>$1</distribute>");

    assertEquals(List.of(), validate(xml));
  }

  @Test
  void aSettingThatOnlyDiffersInCaseIsAWarning() throws Exception {
    // Hop reads element names ignoring case
    String xml =
        pipeline().replaceFirst("<distribute>(\\w)</distribute>", "<DISTRIBUTE>$1</DISTRIBUTE>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    Finding finding = findings.get(0);
    assertEquals(Severity.WARNING, finding.severity());
    assertEquals(Check.SCHEMA, finding.check());
    assertEquals(lineOf(xml, "<DISTRIBUTE>", 1), finding.line());
    assertTrue(
        finding.message().startsWith("<DISTRIBUTE> only differs in case from <distribute>"),
        finding.message());
  }

  @Test
  void aFileThatIsNotWellFormedIsOnlyReportedOnce() throws Exception {
    List<Finding> findings = validate("<pipeline><info>");

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Check.SCHEMA, findings.get(0).check());
  }
}
