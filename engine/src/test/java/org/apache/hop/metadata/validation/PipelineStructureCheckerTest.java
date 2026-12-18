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

package org.apache.hop.metadata.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineStructureCheckerTest {

  @BeforeEach
  void setUp() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(DummyMeta.class.getName(), TransformPluginType.class, Transform.class);
    // Loading logs what it drops, and logging needs a log store to write to.
    HopLogStore.init();
  }

  private static PipelineMeta load(String body) throws Exception {
    String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><pipeline>" + body + "</pipeline>";
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.loadXml(
        XmlHandler.loadXmlString(xml, PipelineMeta.XML_TAG),
        null,
        new MemoryMetadataProvider(),
        new Variables());
    return pipelineMeta;
  }

  /** Hop's verify reports a missing plugin without an error code, naming the plugin id. */
  private static List<ICheckResult> mentioning(List<ICheckResult> remarks, String text) {
    List<ICheckResult> found = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      if (remark.getErrorCode() == null && remark.getText().contains(text)) {
        found.add(remark);
      }
    }
    return found;
  }

  private static List<ICheckResult> withCode(List<ICheckResult> remarks, String code) {
    List<ICheckResult> found = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      if (code.equals(remark.getErrorCode())) {
        found.add(remark);
      }
    }
    return found;
  }

  private static TransformMeta dummy(String name) {
    return new TransformMeta("Dummy", name, new DummyMeta());
  }

  @Test
  void aCleanPipelineHasNoFindings() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>Dummy</type><name>Read</name></transform>
            <transform><type>Dummy</type><name>Write</name></transform>
            <transform><type>Dummy</type><name>Errors</name></transform>
            <order>
              <hop><from>Read</from><to>Write</to><enabled>Y</enabled></hop>
              <hop><from>Read</from><to>Errors</to><enabled>Y</enabled></hop>
            </order>
            <transform_error_handling>
              <error>
                <source_transform>Read</source_transform>
                <target_transform>Errors</target_transform>
                <is_enabled>Y</is_enabled>
              </error>
            </transform_error_handling>
            """);

    assertTrue(PipelineStructureChecker.checkPipeline(pipelineMeta).isEmpty());
  }

  @Test
  void aHopThatLoadingDroppedIsReportedOnTheTransformThatIsThere() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>Dummy</type><name>Gen</name></transform>
            <transform><type>Dummy</type><name>Keep</name></transform>
            <order>
              <hop><from>Gen</from><to>Keep</to><enabled>Y</enabled></hop>
              <hop><from>Gen</from><to>Renamed away</to><enabled>Y</enabled></hop>
              <hop><from>Gone too</from><to>Keep</to><enabled>Y</enabled></hop>
            </order>
            """);

    List<ICheckResult> remarks =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_HOP_TO_UNKNOWN_TRANSFORM);

    assertEquals(2, remarks.size());
    List<String> sources = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      assertEquals(ICheckResult.TYPE_RESULT_ERROR, remark.getType());
      sources.add(remark.getSourceInfo().getName());
    }
    assertTrue(sources.contains("Gen"));
    assertTrue(sources.contains("Keep"));
  }

  /**
   * An undo or redo restores the pipeline in memory, not its file, so the left-out hops are still
   * reported. Saving writes the file without them, so after a save they are not.
   */
  @Test
  void droppedHopsAreReportedUntilThePipelineIsSaved() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>Dummy</type><name>Gen</name></transform>
            <transform><type>Dummy</type><name>Keep</name></transform>
            <order>
              <hop><from>Gen</from><to>Keep</to><enabled>Y</enabled></hop>
              <hop><from>Gen</from><to>Renamed away</to><enabled>Y</enabled></hop>
            </order>
            """);
    String snapshot = pipelineMeta.getXml(new Variables());

    pipelineMeta.restoreContentFromXml(
        XmlHandler.loadXmlString(snapshot, PipelineMeta.XML_TAG),
        null,
        new MemoryMetadataProvider());

    List<ICheckResult> afterUndo =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_HOP_TO_UNKNOWN_TRANSFORM);
    assertEquals(1, afterUndo.size());
    assertSame(pipelineMeta.findTransform("Gen"), afterUndo.get(0).getSourceInfo());

    pipelineMeta.forgetReferencesDroppedOnLoad();

    assertTrue(PipelineStructureChecker.checkPipeline(pipelineMeta).isEmpty());
  }

  @Test
  void errorHandlingThatLoadingDroppedIsReported() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>Dummy</type><name>REST client</name></transform>
            <transform_error_handling>
              <error>
                <source_transform>REST client</source_transform>
                <target_transform>Dummy (do nothing)</target_transform>
                <is_enabled>Y</is_enabled>
              </error>
            </transform_error_handling>
            """);

    List<ICheckResult> remarks =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_ERROR_HANDLING_TO_UNKNOWN_TRANSFORM);

    assertEquals(1, remarks.size());
    assertEquals("REST client", remarks.get(0).getSourceInfo().getName());
  }

  @Test
  void aHopBuiltInCodeToATransformThatIsNotInThePipelineIsReported() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta read = dummy("Read");
    pipelineMeta.addTransform(read);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, dummy("Never added")));

    List<ICheckResult> remarks =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_HOP_TO_UNKNOWN_TRANSFORM);

    assertEquals(1, remarks.size());
    assertSame(read, remarks.get(0).getSourceInfo());
    assertTrue(remarks.get(0).getText().contains("Never added"));
  }

  @Test
  void errorHandlingBuiltInCodeToATransformThatIsNotInThePipelineIsReported() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta read = dummy("Read");
    pipelineMeta.addTransform(read);
    read.setTransformErrorMeta(new TransformErrorMeta(read, dummy("Never added")));

    List<ICheckResult> remarks =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_ERROR_HANDLING_TO_UNKNOWN_TRANSFORM);

    assertEquals(1, remarks.size());
    assertSame(read, remarks.get(0).getSourceInfo());
  }

  @Test
  void aSecondTransformWithTheSameNameIsReportedIgnoringCase() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta first = dummy("Lookup");
    TransformMeta second = dummy("LOOKUP");
    pipelineMeta.addTransform(first);
    pipelineMeta.addTransform(dummy("Other"));
    pipelineMeta.addTransform(second);

    List<ICheckResult> remarks =
        withCode(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            PipelineStructureChecker.ERROR_DUPLICATE_TRANSFORM_NAME);

    assertEquals(1, remarks.size());
    assertSame(second, remarks.get(0).getSourceInfo());
  }

  @Test
  void aTransformWhosePluginIsNotInstalledIsReported() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>ThisTransformPluginIsNotInstalled</type><name>Exotic</name></transform>
            <transform><type>Dummy</type><name>Fine</name></transform>
            """);

    List<ICheckResult> remarks =
        mentioning(
            PipelineStructureChecker.checkPipeline(pipelineMeta),
            "ThisTransformPluginIsNotInstalled");

    assertEquals(1, remarks.size());
    assertEquals("Exotic", remarks.get(0).getSourceInfo().getName());
    assertTrue(remarks.get(0).getText().contains("ThisTransformPluginIsNotInstalled"));
  }

  @Test
  void knownTransformPluginsAreTheRegisteredOnes() {
    assertTrue(PipelineStructureChecker.isKnownTransformPlugin("Dummy"));
    assertFalse(
        PipelineStructureChecker.isKnownTransformPlugin("ThisTransformPluginIsNotInstalled"));
    assertFalse(PipelineStructureChecker.isKnownTransformPlugin(""));
    assertFalse(PipelineStructureChecker.isKnownTransformPlugin(null));
  }

  /** Verify reports the new checks once, and the missing plugin once, as it did before. */
  @Test
  void verifyReportsTheStructureOnceAndTheMissingPluginOnce() throws Exception {
    PipelineMeta pipelineMeta =
        load(
            """
            <transform><type>ThisTransformPluginIsNotInstalled</type><name>Exotic</name></transform>
            <transform><type>Dummy</type><name>Gen</name></transform>
            <order>
              <hop><from>Gen</from><to>Renamed away</to><enabled>Y</enabled></hop>
            </order>
            """);

    List<ICheckResult> remarks = new ArrayList<>();
    pipelineMeta.checkTransforms(
        remarks, false, null, new Variables(), new MemoryMetadataProvider());

    assertEquals(1, mentioning(remarks, "ThisTransformPluginIsNotInstalled").size());
    assertEquals(
        1, withCode(remarks, PipelineStructureChecker.ERROR_HOP_TO_UNKNOWN_TRANSFORM).size());
  }

  /** Verifying a selection only reports the structure of the selected transforms. */
  @Test
  void verifyingASelectionLeavesOutTheOtherTransforms() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta first = dummy("Lookup");
    TransformMeta second = dummy("Lookup");
    TransformMeta other = dummy("Other");
    pipelineMeta.addTransform(first);
    pipelineMeta.addTransform(second);
    pipelineMeta.addTransform(other);
    other.setSelected(true);

    List<ICheckResult> remarks = new ArrayList<>();
    pipelineMeta.checkTransforms(
        remarks, true, null, new Variables(), new MemoryMetadataProvider());
    assertTrue(
        withCode(remarks, PipelineStructureChecker.ERROR_DUPLICATE_TRANSFORM_NAME).isEmpty());

    second.setSelected(true);
    pipelineMeta.checkTransforms(
        remarks, true, null, new Variables(), new MemoryMetadataProvider());
    assertEquals(
        1, withCode(remarks, PipelineStructureChecker.ERROR_DUPLICATE_TRANSFORM_NAME).size());
  }
}
