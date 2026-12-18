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

package org.apache.hop.pipeline.edit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit.AddHop;
import org.apache.hop.pipeline.edit.PipelineEdit.AddNote;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ChangeHop;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteHop;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.RenameTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ReplaceTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.SetTransformLocation;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class PipelineEditorTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  /** A transform with properties to configure, saved as a Dummy. */
  @Getter
  @Setter
  public static class ConfigurableMeta extends DummyMeta {
    @HopMetadataProperty private boolean header;

    @HopMetadataProperty(key = "file")
    private FileSettings file;
  }

  @Getter
  @Setter
  public static class FileSettings {
    @HopMetadataProperty private String name;
  }

  /** Writes down what the editor reports for undo. */
  static class Recorder implements IEditUndoListener {
    final List<String> records = new ArrayList<>();
    int restored;

    @Override
    public void added(Object[] objects, int[] positions, boolean nextAlso) {
      records.add("added " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void deleted(Object[] objects, int[] positions, boolean nextAlso) {
      records.add("deleted " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso) {
      records.add("changed " + describe(before) + (nextAlso ? " +" : ""));
    }

    @Override
    public void moved(
        Object[] objects, int[] positions, Point[] previous, Point[] current, boolean nextAlso) {
      records.add("moved " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void restored() {
      restored++;
    }

    private static String describe(Object[] objects) {
      Object object = objects[0];
      if (object instanceof TransformMeta transform) {
        return transform.getName();
      }
      if (object instanceof PipelineHopMeta hop) {
        return hop.getFromTransform().getName() + "->" + hop.getToTransform().getName();
      }
      if (object instanceof NotePadMeta) {
        return "note";
      }
      return String.valueOf(object);
    }
  }

  private static PipelineMeta pipeline(String... names) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    int x = 100;
    for (String name : names) {
      TransformMeta transform = new TransformMeta("Dummy", name, new DummyMeta());
      transform.setLocation(x, 100);
      pipelineMeta.addTransform(transform);
      x += 150;
    }
    return pipelineMeta;
  }

  private static void hop(PipelineMeta pipelineMeta, String from, String to) {
    pipelineMeta.addPipelineHop(
        new PipelineHopMeta(pipelineMeta.findTransform(from), pipelineMeta.findTransform(to)));
  }

  private static String transformXml(String pluginId, String name) throws HopException {
    ITransformMeta meta = "Injector".equals(pluginId) ? new InjectorMeta() : new DummyMeta();
    TransformMeta transform = new TransformMeta(pluginId, name, meta);
    transform.setLocation(new Point(100, 80));
    return transform.getXml();
  }

  @Test
  void aBatchAddsConnectsAndRenamesTransforms() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Input");
    Recorder undo = new Recorder();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
            new AddHop("Input", "Check", true),
            new RenameTransform("Check", "Validate")),
        null,
        undo);

    TransformMeta validate = pipelineMeta.findTransform("Validate");
    assertNotNull(validate);
    assertEquals("Dummy", validate.getTransformPluginId());
    assertEquals(new Point(250, 100), validate.getLocation());
    assertNull(pipelineMeta.findTransform("Check"));
    PipelineHopMeta hop =
        pipelineMeta.findPipelineHop(pipelineMeta.findTransform("Input"), validate);
    assertNotNull(hop);
    assertTrue(hop.isEnabled());
    // All records but the last are chained, so one undo takes the batch back.
    assertEquals(List.of("added Check +", "added Input->Check +", "changed Check"), undo.records);
    assertEquals(0, undo.restored);
  }

  @Test
  void checkSeesTransformsAddedEarlierInTheBatch() {
    PipelineMeta pipelineMeta = pipeline("Input");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta,
            List.of(
                new AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
                new AddHop("Input", "Check", true),
                new ConfigureTransform("Check", Map.of("header", "Y")),
                new AddHop("Missing", "Check", true),
                new AddTransform("Input", "Dummy", 0, 0, null, Map.of()),
                new AddTransform("Other", "NoSuchPlugin", 0, 0, null, Map.of())),
            null);

    assertFalse(checks.get(0).blocked());
    assertFalse(checks.get(1).blocked());
    assertFalse(checks.get(2).blocked());
    assertTrue(checks.get(3).blocked());
    assertEquals("From transform not found: Missing", checks.get(3).message());
    assertTrue(checks.get(4).blocked());
    assertEquals("Transform name already exists: Input", checks.get(4).message());
    assertTrue(checks.get(5).blocked());
    assertEquals("Unknown transform plugin: NoSuchPlugin", checks.get(5).message());
  }

  @Test
  void aHopThatClosesALoopIsBlockedWithTheLoop() {
    PipelineMeta pipelineMeta = pipeline("A", "B", "C");
    hop(pipelineMeta, "A", "B");
    hop(pipelineMeta, "B", "C");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta, List.of(new AddHop("C", "A", true), new AddHop("A", "A", true)), null);

    assertTrue(checks.get(0).blocked());
    assertEquals("This hop would form a loop: C -> A -> B -> C", checks.get(0).message());
    assertTrue(checks.get(1).blocked());
    assertEquals("Hop cannot connect a transform to itself", checks.get(1).message());
  }

  @Test
  void reversingAHopInOneBatchIsNotALoop() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");
    List<PipelineEdit> edits = List.of(new AddHop("B", "A", true), new DeleteHop("A", "B"));

    List<EditCheck> checks = PipelineEditor.check(pipelineMeta, edits, null);
    assertFalse(checks.get(0).blocked(), checks.get(0).message());
    assertFalse(checks.get(1).blocked(), checks.get(1).message());

    PipelineEditor.apply(pipelineMeta, edits, null);
    assertEquals(1, pipelineMeta.nrPipelineHops());
    assertEquals("B", pipelineMeta.getPipelineHop(0).getFromTransform().getName());
  }

  @Test
  void aLoopThroughARenamedTransformIsFound() {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta,
            List.of(new RenameTransform("B", "B2"), new AddHop("B2", "A", true)),
            null);

    assertFalse(checks.get(0).blocked());
    assertTrue(checks.get(1).blocked());
    assertEquals("This hop would form a loop: B2 -> A -> B2", checks.get(1).message());
  }

  @Test
  void anExistingHopIsAWarning() {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");

    EditCheck check =
        PipelineEditor.check(pipelineMeta, List.of(new AddHop("A", "B", true)), null).get(0);

    assertFalse(check.blocked());
    assertTrue(check.isWarning());
    assertEquals("Hop already exists", check.message());
  }

  @Test
  void aFailureInTheDryRunLeavesThePipelineAlone() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Input");
    pipelineMeta.clearChanged();
    Recorder undo = new Recorder();

    assertThrows(
        HopException.class,
        () ->
            PipelineEditor.apply(
                pipelineMeta,
                List.of(
                    new AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
                    new AddHop("Check", "Missing", true)),
                null,
                undo));

    assertNull(pipelineMeta.findTransform("Check"));
    assertEquals(1, pipelineMeta.nrTransforms());
    assertTrue(undo.records.isEmpty(), "nothing reached the pipeline, so nothing to undo");
    assertFalse(pipelineMeta.hasChanged());
  }

  @Test
  void anEditThatFailsOnThePipelineItselfIsRolledBack() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Input");
    String before = pipelineMeta.getXml(new Variables());
    // Unsaved changes from before the batch.
    pipelineMeta.setChanged();
    Recorder undo = new Recorder();

    // Without the dry run, as when the pipeline could not be copied.
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                PipelineEditor.applyOrRestore(
                    pipelineMeta,
                    before,
                    List.of(
                        new AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
                        new AddHop("Check", "Missing", true)),
                    undo,
                    null));

    assertTrue(e.getMessage().contains("Change 2 could not be applied"), e.getMessage());
    assertNull(pipelineMeta.findTransform("Check"), "the first edit must be rolled back");
    assertNotNull(pipelineMeta.findTransform("Input"));
    assertEquals(1, pipelineMeta.nrTransforms());
    assertTrue(pipelineMeta.hasChanged(), "the unsaved changes still ask to be saved");
    assertEquals(List.of("added Check +"), undo.records);
    assertEquals(1, undo.restored, "the undo history hears that the pipeline was put back");
  }

  @Test
  void deletingATransformAlsoDeletesItsHops() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Input", "Output");
    hop(pipelineMeta, "Input", "Output");
    Recorder undo = new Recorder();

    // As models write it: the transform first, then the hop that deleting it already removes.
    PipelineEditor.apply(
        pipelineMeta,
        List.of(new DeleteTransform("Output"), new DeleteHop("Input", "Output")),
        null,
        undo);

    assertNull(pipelineMeta.findTransform("Output"));
    assertEquals(0, pipelineMeta.nrPipelineHops());
    assertEquals(List.of("deleted Input->Output +", "deleted Output"), undo.records);
  }

  @Test
  void changeHopDisablesAndEnablesAHop() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");
    Recorder undo = new Recorder();

    PipelineEditor.apply(pipelineMeta, List.of(new ChangeHop("A", "B", false)), null, undo);
    assertFalse(pipelineMeta.getPipelineHop(0).isEnabled());
    assertEquals(List.of("changed A->B"), undo.records);

    PipelineEditor.apply(pipelineMeta, List.of(new ChangeHop("A", "B", null)), null);
    assertFalse(pipelineMeta.getPipelineHop(0).isEnabled(), "null leaves the flag as it is");

    PipelineEditor.apply(pipelineMeta, List.of(new ChangeHop("A", "B", true)), null);
    assertTrue(pipelineMeta.getPipelineHop(0).isEnabled());
  }

  @Test
  void aDisabledHopCanBeFoundToDeleteOrWarnAbout() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");
    pipelineMeta.getPipelineHop(0).setEnabled(false);

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta, List.of(new AddHop("A", "B", true), new DeleteHop("A", "B")), null);
    assertEquals("Hop already exists", checks.get(0).message());
    assertFalse(checks.get(1).blocked(), checks.get(1).message());

    PipelineEditor.apply(pipelineMeta, List.of(new DeleteHop("A", "B")), null);
    assertEquals(0, pipelineMeta.nrPipelineHops());
  }

  @Test
  void aHopTheBatchDeletesCannotBeChanged() {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta, List.of(new ChangeHop("A", "B", false), new DeleteHop("A", "B")), null);

    assertTrue(checks.get(0).blocked());
    assertEquals("Hop not found", checks.get(0).message());
    assertFalse(checks.get(1).blocked());
  }

  @Test
  void configureSetsNestedProperties() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    ConfigurableMeta meta = new ConfigurableMeta();
    TransformMeta transform = new TransformMeta("Dummy", "Read", meta);
    transform.setLocation(100, 100);
    pipelineMeta.addTransform(transform);
    pipelineMeta.clearChanged();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new ConfigureTransform("Read", Map.of("file.name", "${INPUT}/a.csv", "header", "Y"))),
        null);

    assertEquals("${INPUT}/a.csv", meta.getFile().getName());
    assertTrue(meta.isHeader());
    assertTrue(pipelineMeta.hasChanged());
  }

  @Test
  void configureNeedsProperties() {
    PipelineMeta pipelineMeta = pipeline("Read");

    EditCheck check =
        PipelineEditor.check(pipelineMeta, List.of(new ConfigureTransform("Read", Map.of())), null)
            .get(0);

    assertTrue(check.blocked());
    assertEquals("No configuration parameters", check.message());
  }

  @Test
  void replaceKeepsNameAndLocation() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Check");
    pipelineMeta.findTransform("Check").setLocation(new Point(50, 60));
    ITransformMeta original = pipelineMeta.findTransform("Check").getTransform();
    String xml = transformXml("Dummy", "Other");
    Recorder undo = new Recorder();

    EditCheck check =
        PipelineEditor.check(pipelineMeta, List.of(new ReplaceTransform("Check", xml)), null)
            .get(0);
    assertFalse(check.blocked());
    assertEquals("Replaces the configuration of Check", check.message());

    PipelineEditor.apply(pipelineMeta, List.of(new ReplaceTransform("Check", xml)), null, undo);

    assertEquals(1, pipelineMeta.nrTransforms());
    TransformMeta updated = pipelineMeta.findTransform("Check");
    assertNotNull(updated);
    assertNotSame(original, updated.getTransform(), "the configuration comes from the XML");
    assertEquals(new Point(50, 60), updated.getLocation());
    assertEquals("Dummy", updated.getTransformPluginId());
    assertEquals(List.of("changed Check"), undo.records);
  }

  @Test
  void replaceWithAnotherPluginIsBlocked() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Check");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta,
            List.of(
                new ReplaceTransform("Check", transformXml("Injector", "Other")),
                new ReplaceTransform("Check", "<not-a-transform/>"),
                new ReplaceTransform("Check", "")),
            null);

    assertTrue(checks.get(0).blocked());
    assertEquals(
        "XML plugin id Injector does not match existing transform Dummy", checks.get(0).message());
    assertTrue(checks.get(1).blocked());
    assertEquals("Invalid transform XML", checks.get(1).message());
    assertTrue(checks.get(2).blocked());
    assertEquals("Transform XML is required", checks.get(2).message());
  }

  @Test
  void addTransformFromXmlKeepsItsConfigurationUnderTheNewName() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform("Copy", "Dummy", 300, 200, transformXml("Dummy", "Other"), Map.of())),
        null);

    TransformMeta copy = pipelineMeta.findTransform("Copy");
    assertNotNull(copy);
    assertNull(pipelineMeta.findTransform("Other"));
    assertEquals(new Point(300, 200), copy.getLocation());
    assertTrue(copy.getTransform() instanceof DummyMeta);
  }

  @Test
  void locationAndNotes() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A");
    Recorder undo = new Recorder();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new SetTransformLocation("A", 400, 300),
            new AddNote("  Reads the orders  ", 10, 20, 200, null)),
        null,
        undo);

    assertEquals(new Point(400, 300), pipelineMeta.findTransform("A").getLocation());
    NotePadMeta note = pipelineMeta.getNote(0);
    assertEquals("Reads the orders", note.getNote());
    assertEquals(new Point(10, 20), note.getLocation());
    assertEquals(200, note.getWidth());
    assertEquals(List.of("moved A +", "added note"), undo.records);
  }

  @Test
  void dryRunReturnsTheChangedPipelineAndLeavesTheOriginal() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Input");

    String xml =
        PipelineEditor.dryRun(
            pipelineMeta,
            List.of(new AddTransform("Check", "Dummy", 250, 100, null, Map.of())),
            null);

    assertTrue(xml.contains("<name>Check</name>"), xml);
    assertNull(pipelineMeta.findTransform("Check"));
  }

  @Test
  void anUnknownPluginFailsWithItsId() {
    HopException e =
        assertThrows(
            HopException.class, () -> PipelineEditor.loadTransformMeta("NoSuchTransformPlugin"));
    assertEquals("Unknown transform plugin: NoSuchTransformPlugin", e.getMessage().trim());
    assertNull(e.getCause());
  }

  @Test
  void requiredValuesAreChecked() {
    PipelineMeta pipelineMeta = pipeline("A");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta,
            Arrays.asList(
                new AddTransform("B", "", 0, 0, null, Map.of()),
                new AddTransform("", "Dummy", 0, 0, null, Map.of()),
                new RenameTransform("", "B"),
                new RenameTransform("A", ""),
                new AddHop("A", "", true),
                new AddNote("", 0, 0, null, null),
                null),
            null);

    assertEquals("A transform plugin ID is required", checks.get(0).message());
    assertEquals("A transform name is required", checks.get(1).message());
    assertEquals("A transform name is required", checks.get(2).message());
    assertEquals("A new transform name is required", checks.get(3).message());
    assertEquals("A hop needs a transform to start from and one to go to", checks.get(4).message());
    assertEquals("A note needs text", checks.get(5).message());
    assertEquals("There is no change to make", checks.get(6).message());
    for (EditCheck check : checks) {
      assertTrue(check.blocked(), check.message());
    }
  }
}
