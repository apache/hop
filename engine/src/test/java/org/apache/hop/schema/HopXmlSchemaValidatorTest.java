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

package org.apache.hop.schema;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import javax.xml.XMLConstants;
import javax.xml.transform.dom.DOMSource;
import javax.xml.validation.SchemaFactory;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class HopXmlSchemaValidatorTest {

  @TempDir Path folder;

  /** read to out, both Dummy, with a note and error handling, as Hop GUI saves it. */
  private static String pipeline() throws HopException {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    read.setLocation(100, 100);
    TransformMeta out = new TransformMeta("Dummy", "out", new DummyMeta());
    out.setLocation(300, 100);
    pipelineMeta.addTransform(read);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, out));
    pipelineMeta.addNote(new NotePadMeta("a note", 10, 10, 100, 50));
    TransformErrorMeta errorMeta = new TransformErrorMeta(read, out);
    errorMeta.setEnabled(true);
    read.setTransformErrorMeta(errorMeta);
    return XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables());
  }

  private static String workflow() throws HopException {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    dummy.setLocation(200, 100);
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    return XmlHandler.getXmlHeader() + workflowMeta.getXml(new Variables());
  }

  private static List<Finding> validate(String xml) throws HopException {
    return new HopXmlSchemaValidator().validate(xml.getBytes(UTF_8));
  }

  private static List<Finding> errors(List<Finding> findings) {
    return findings.stream().filter(f -> f.severity() == Severity.ERROR).toList();
  }

  /** The line of the first occurrence of a text, from 1. */
  private static int lineOf(String xml, String text) {
    return (int) xml.substring(0, xml.indexOf(text)).chars().filter(c -> c == '\n').count() + 1;
  }

  @Test
  void whatHopWritesIsValid() throws Exception {
    assertEquals(List.of(), validate(pipeline()));
    assertEquals(List.of(), validate(workflow()));
  }

  @Test
  void aMisspelledSettingIsAnErrorInItsTransformAndLine() throws Exception {
    String xml =
        pipeline().replaceFirst("<distribute>(\\w)</distribute>", "<distributes>$1</distributes>");

    List<Finding> errors = errors(validate(xml));

    assertEquals(1, errors.size(), errors.toString());
    Finding error = errors.get(0);
    assertEquals("transform 'read' (Dummy)", error.part());
    assertEquals(lineOf(xml, "<distributes>"), error.line());
    assertTrue(error.message().contains("distributes"), error.message());
  }

  @Test
  void hopsAndErrorHandlingNameTransformsThatExist() throws Exception {
    String toNothing = pipeline().replace("<to>out</to>", "<to>missing</to>");
    String sourceNothing =
        pipeline()
            .replace(
                "<source_transform>read</source_transform>",
                "<source_transform>gone</source_transform>");

    List<Finding> hopErrors = errors(validate(toNothing));
    List<Finding> errorHandlingErrors = errors(validate(sourceNothing));

    assertEquals(1, hopErrors.size(), hopErrors.toString());
    assertTrue(hopErrors.get(0).message().contains("missing"), hopErrors.toString());
    assertEquals(1, errorHandlingErrors.size(), errorHandlingErrors.toString());
    assertTrue(
        errorHandlingErrors.get(0).message().contains("gone"), errorHandlingErrors.toString());
    // Where the name is, not at the end of the file
    assertEquals(lineOf(toNothing, "<to>missing"), hopErrors.get(0).line());
    assertEquals(
        lineOf(sourceNothing, "<source_transform>gone"), errorHandlingErrors.get(0).line());
  }

  @Test
  void aNameThatOnlyDiffersInCaseIsAWarning() throws Exception {
    String pipeline =
        pipeline()
            .replace("<to>out</to>", "<to>OUT</to>")
            .replace(
                "<target_transform>out</target_transform>",
                "<target_transform>Out</target_transform>");
    String workflow = workflow().replace("<to>Nothing</to>", "<to>NOTHING</to>");

    List<Finding> pipelineFindings = validate(pipeline);
    List<Finding> workflowFindings = validate(workflow);

    assertEquals(List.of(), errors(pipelineFindings));
    assertEquals(2, pipelineFindings.size(), pipelineFindings.toString());
    Finding hop = pipelineFindings.get(0);
    assertEquals(Severity.WARNING, hop.severity());
    assertEquals(lineOf(pipeline, "<to>OUT"), hop.line());
    assertTrue(
        hop.message().startsWith("'OUT' only differs in case from the name of transform 'out'"),
        hop.message());
    assertEquals(lineOf(pipeline, "<target_transform>Out"), pipelineFindings.get(1).line());
    assertEquals(List.of(), errors(workflowFindings));
    assertEquals(1, workflowFindings.size(), workflowFindings.toString());
    assertTrue(
        workflowFindings.get(0).message().contains("name of action 'Nothing'"),
        workflowFindings.toString());

    // Hop finds the transform, and writes its name as it is
    PipelineMeta read =
        new PipelineMeta(
            XmlHandler.getSubNode(XmlHandler.loadXmlString(pipeline), PipelineMeta.XML_TAG),
            new MemoryMetadataProvider());
    String saved = read.getXml(new Variables());
    assertTrue(saved.contains("<to>out</to>"), saved);
    assertTrue(saved.contains("<target_transform>out</target_transform>"), saved);
  }

  @Test
  void aTransformThatWritesItsOwnXmlIsNotCheckedInside() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            OwnXmlTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    OwnXmlTransformMeta own = new OwnXmlTransformMeta();
    own.setUrl("https://hop.apache.org");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("own");
    pipelineMeta.addTransform(new TransformMeta(OwnXmlTransformMeta.ID, "fetch", own));
    String xml = XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables());
    assertTrue(xml.contains("<url>https://hop.apache.org</url>"), xml);

    assertEquals(List.of(), validate(xml));
    String xsd = HopXmlSchemas.toXml(HopXmlSchemas.transform(OwnXmlTransformMeta.ID));
    assertTrue(xsd.contains("writes its own XML"), xsd);
    assertTrue(HopXmlSchemas.writesOwnXml(OwnXmlTransformMeta.class, BaseTransformMeta.class));
    // Plugins written from their annotated fields keep their checks
    assertFalse(HopXmlSchemas.writesOwnXml(DummyMeta.class, BaseTransformMeta.class));
    assertFalse(HopXmlSchemas.writesOwnXml(ActionDummy.class, ActionBase.class));
  }

  @Test
  void transformAndActionNamesAreUnique() throws Exception {
    String pipeline =
        pipeline()
            .replace("<name>out</name>", "<name>read</name>")
            .replace("<to>out</to>", "<to>read</to>");
    String workflow =
        workflow()
            .replace("<name>Nothing</name>", "<name>Start</name>")
            .replace("<to>Nothing</to>", "<to>Start</to>");

    List<Finding> pipelineErrors = errors(validate(pipeline));
    List<Finding> workflowErrors = errors(validate(workflow));

    assertTrue(
        pipelineErrors.stream().anyMatch(f -> f.message().contains("Duplicate key value [read]")),
        pipelineErrors.toString());
    assertTrue(
        workflowErrors.stream().anyMatch(f -> f.message().contains("Duplicate key value [Start]")),
        workflowErrors.toString());
  }

  @Test
  void aVariableInABooleanIsAnError() throws Exception {
    String xml =
        workflow().replaceFirst("<parallel>N</parallel>", "<parallel>\\${PARALLEL}</parallel>");

    List<Finding> errors = errors(validate(xml));

    // Reported once: the follow-up "not valid for its type" error is left out
    assertEquals(1, errors.size(), errors.toString());
    assertTrue(errors.get(0).part().startsWith("action '"), errors.toString());
    assertTrue(errors.get(0).message().contains("${PARALLEL}"), errors.toString());
  }

  @Test
  void aTransformWhosePluginIsMissingIsAWarning() throws Exception {
    String xml = pipeline().replaceFirst("<type>Dummy</type>", "<type>NoSuchPlugin</type>");

    List<Finding> findings = validate(xml);

    assertEquals(1, findings.size(), findings.toString());
    assertEquals(Severity.WARNING, findings.get(0).severity());
    assertTrue(findings.get(0).message().contains("NoSuchPlugin"), findings.toString());
  }

  @Test
  void aFileThatIsNotAPipelineOrNotXmlIsAnError() throws Exception {
    List<Finding> notAPipeline = validate("<transformation><info/></transformation>");
    List<Finding> notXml = validate(pipeline().replace("</info>", "</inf>"));

    assertEquals(1, notAPipeline.size(), notAPipeline.toString());
    assertTrue(notAPipeline.get(0).message().contains("<transformation>"), notAPipeline.toString());
    assertTrue(errors(notXml).size() >= 1, notXml.toString());
    assertTrue(notXml.get(0).line() > 0, notXml.toString());
  }

  @Test
  void everySchemaIsAValidXmlSchema() throws Exception {
    SchemaFactory factory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
    List<String> names = HopXmlSchemas.names();
    assertTrue(names.contains("transform/Dummy"), names.toString());
    assertTrue(names.contains("action/SPECIAL"), names.toString());
    List<String> problems = new ArrayList<>();
    for (String name : names) {
      try {
        factory.newSchema(new DOMSource(HopXmlSchemas.byName(name)));
      } catch (Exception e) {
        problems.add(name + ": " + e.getMessage());
      }
    }
    assertEquals(List.of(), problems);
  }

  @Test
  void theCommandValidatesFilesAndExportsTheSchemas() throws Exception {
    Path good = folder.resolve("good.hpl");
    Path bad = folder.resolve("bad.hwf");
    Files.writeString(good, pipeline());
    Files.writeString(bad, workflow().replace("<to>Nothing</to>", "<to>Something</to>"));

    HopSchemaCommand command = new HopSchemaCommand();
    command.initialize(null, Variables.getADefaultVariableSpace(), null);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    command.setOut(new PrintStream(out, true, UTF_8));
    command.setValidate(
        List.of(good.toString(), bad.toString(), folder.resolve("missing.hpl").toString()));

    assertTrue(command.isStdoutReserved());
    assertEquals(1, command.call());
    String printed = out.toString(UTF_8);
    assertTrue(
        printed.contains(bad + ": error at line " + lineOf(Files.readString(bad), "<to>Something")),
        printed);
    // A file that can't be read is an error, and the others are still validated
    assertTrue(printed.contains("missing.hpl: error: Unable to read"), printed);
    assertTrue(printed.contains("3 files validated: 2 errors, 0 warnings"), printed);

    command.setValidate(List.of(good.toString()));
    assertEquals(0, command.call());

    HopSchemaCommand export = new HopSchemaCommand();
    export.initialize(null, Variables.getADefaultVariableSpace(), null);
    export.setOut(new PrintStream(new ByteArrayOutputStream(), true, UTF_8));
    export.setOutputFolder(folder.resolve("export").toString());
    export.setXmlSchemas(true);
    assertEquals(0, export.call());
    assertTrue(Files.exists(folder.resolve("export/xml/pipeline.xsd")));
    assertTrue(Files.exists(folder.resolve("export/xml/workflow.xsd")));
    assertTrue(Files.exists(folder.resolve("export/xml/transforms/Dummy.xsd")));
    assertTrue(Files.exists(folder.resolve("export/xml/actions/SPECIAL.xsd")));
    // Only the XML Schemas: --xml without -m or -x
    assertTrue(Files.notExists(folder.resolve("export/metadata")));
  }
}
