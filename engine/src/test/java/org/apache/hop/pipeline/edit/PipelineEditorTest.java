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
import java.util.TreeMap;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit.AddHop;
import org.apache.hop.pipeline.edit.PipelineEdit.AddNote;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ArrangeTransforms;
import org.apache.hop.pipeline.edit.PipelineEdit.ChangeHop;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteHop;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.RenameTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ReplaceTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.SetTransformLocation;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformIOMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transform.stream.IStream.StreamType;
import org.apache.hop.pipeline.transform.stream.Stream;
import org.apache.hop.pipeline.transform.stream.StreamIcon;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

// A full reset and init, not a bare HopEnvironment.init(): that skips the scan of a plugin type
// an earlier test already registered a single plugin of. The extension runs before @BeforeAll.
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineEditorTest {

  @BeforeAll
  static void registerTestPlugins() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            ConfigurableMeta.class.getName(), TransformPluginType.class, Transform.class);
    PluginRegistry.getInstance()
        .registerPluginClass(
            RoutingMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  static final String ROUTING = "PipelineEditorTestRouting";

  /**
   * Sends rows to a target transform it names, as Filter rows does: through a target stream, and in
   * a property of its own that {@link #handleStreamSelection} keeps up to date.
   */
  @Transform(id = ROUTING, name = "Routing", description = "Sends rows to a target")
  @Getter
  @Setter
  public static class RoutingMeta extends DummyMeta {
    @HopMetadataProperty private String target;

    @Override
    public ITransformIOMeta getTransformIOMeta() {
      ITransformIOMeta ioMeta = super.getTransformIOMeta(false);
      if (ioMeta == null) {
        ioMeta = new TransformIOMeta(true, true, false, false, false, false);
        ioMeta.addStream(new Stream(StreamType.TARGET, null, "Target", StreamIcon.TARGET, target));
        setTransformIOMeta(ioMeta);
      }
      return ioMeta;
    }

    @Override
    public void searchInfoAndTargetTransforms(List<TransformMeta> transforms) {
      for (IStream stream : getTransformIOMeta().getTargetStreams()) {
        stream.setTransformMeta(TransformMeta.findTransform(transforms, stream.getSubject()));
      }
    }

    @Override
    public void handleStreamSelection(IStream stream) {
      if (stream.getTransformMeta() != null) {
        target = stream.getTransformMeta().getName();
      }
    }
  }

  /** A transform plugin with properties to configure. */
  @Transform(id = CONFIGURABLE, name = "Configurable", description = "A transform to configure")
  @Getter
  @Setter
  public static class ConfigurableMeta extends DummyMeta {
    @HopMetadataProperty private boolean header;

    @HopMetadataProperty(key = "file")
    private FileSettings file;

    @HopMetadataProperty private Format format;

    @HopMetadataProperty private double ratio;
  }

  static final String CONFIGURABLE = "PipelineEditorTestConfigurable";

  /** Stored by code, shown by description. */
  public enum Format implements IEnumHasCodeAndDescription {
    CSV("csv", "Comma separated"),
    JSON("json", "JSON lines");

    private final String code;
    private final String description;

    Format(String code, String description) {
      this.code = code;
      this.description = description;
    }

    @Override
    public String getCode() {
      return code;
    }

    @Override
    public String getDescription() {
      return description;
    }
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
    // The records are handed over once the batch applied: the first starts an undo step and the
    // others join it, so one undo takes the batch back.
    assertEquals(
        List.of("added Validate", "added Input->Validate +", "changed Check +"), undo.records);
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
    // The transform exists by then: the check goes on to the properties a Dummy doesn't have.
    assertTrue(checks.get(2).blocked());
    assertEquals(
        "None of the properties can be set on transform Check: header", checks.get(2).message());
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
    assertEquals(List.of(), undo.records, "a batch that fails records nothing");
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
    assertEquals(List.of("deleted Input->Output", "deleted Output +"), undo.records);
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

    assertEquals(
        "Hop already exists",
        PipelineEditor.check(pipelineMeta, List.of(new AddHop("A", "B", true)), null)
            .get(0)
            .message());
    EditCheck delete =
        PipelineEditor.check(pipelineMeta, List.of(new DeleteHop("A", "B")), null).get(0);
    assertFalse(delete.blocked(), delete.message());
    // The delete goes first, so the hop added after it is a new one.
    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta, List.of(new AddHop("A", "B", true), new DeleteHop("A", "B")), null);
    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(EditCheck.ok(), checks.get(1));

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
    TransformMeta transform = new TransformMeta(CONFIGURABLE, "Read", meta);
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

  /**
   * The element of a transform doesn't have its error handling. Without that, the hop to where the
   * failed rows go would get a part of the rows that didn't fail.
   */
  @Test
  void replaceKeepsTheErrorHandling() throws Exception {
    PipelineMeta pipelineMeta = pipeline("Check", "Good", "Bad");
    PipelineEditor.apply(
        pipelineMeta,
        List.of(new AddHop("Check", "Good", true), new AddHop("Check", "Bad", true)),
        null);
    TransformMeta check = pipelineMeta.findTransform("Check");
    TransformErrorMeta errorMeta = new TransformErrorMeta(check, pipelineMeta.findTransform("Bad"));
    errorMeta.setEnabled(true);
    errorMeta.setMaxErrors("100");
    check.setTransformErrorMeta(errorMeta);
    List<PipelineEdit> edits =
        List.of(new ReplaceTransform("Check", transformXml("Dummy", "Other")));

    String proposed = PipelineEditor.dryRun(pipelineMeta, edits, null);
    assertTrue(proposed.contains("<source_transform>Check</source_transform>"), proposed);
    assertTrue(proposed.contains("<target_transform>Bad</target_transform>"), proposed);
    assertTrue(proposed.contains("<max_errors>100</max_errors>"), proposed);

    PipelineEditor.apply(pipelineMeta, edits, null);
    errorMeta = pipelineMeta.findTransform("Check").getTransformErrorMeta();
    assertNotNull(errorMeta);
    assertTrue(errorMeta.isEnabled());
    assertEquals("Bad", errorMeta.getTargetTransform().getName());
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
    assertEquals(List.of("moved A", "added note +"), undo.records);
  }

  @Test
  void arrangePutsTheTransformsInTheOrderOfTheirHops() throws Exception {
    PipelineMeta pipelineMeta = pipeline("C", "A");
    pipelineMeta.addNote(new NotePadMeta("Sorts the orders", 110, 160, 100, 20));
    pipelineMeta.addNote(new NotePadMeta("Far away", 3000, 3000, 100, 20));
    Recorder undo = new Recorder();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform("B", "Dummy", 0, 0, null, null),
            new AddHop("A", "B", true),
            new AddHop("B", "C", false),
            new ArrangeTransforms(List.of())),
        null,
        undo);

    Point a = pipelineMeta.findTransform("A").getLocation();
    Point b = pipelineMeta.findTransform("B").getLocation();
    Point c = pipelineMeta.findTransform("C").getLocation();
    assertTrue(a.x < b.x && b.x < c.x, a + " " + b + " " + c);
    assertEquals(List.of(a.y, a.y), List.of(b.y, c.y));
    // The note next to C goes along with it, the other one stays
    Point note = pipelineMeta.getNote(0).getLocation();
    assertTrue(note.x >= c.x && note.y > c.y, c + " " + note);
    assertEquals(new Point(3000, 3000), pipelineMeta.getNote(1).getLocation());
    assertEquals(
        List.of("added B", "added A->B +", "added B->C +", "moved C +", "moved note +"),
        undo.records);
  }

  @Test
  void arrangeCanLeaveTheOtherTransformsWhereTheyAre() throws Exception {
    PipelineMeta pipelineMeta = pipeline("mine", "B", "A");
    pipelineMeta.findTransform("B").setLocation(400, 304);
    pipelineMeta.findTransform("A").setLocation(400, 304);
    hop(pipelineMeta, "mine", "A");
    hop(pipelineMeta, "A", "B");
    List<Object> moved = new ArrayList<>();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(new ArrangeTransforms(List.of("B", " a "))),
        null,
        new Recorder() {
          @Override
          public void moved(
              Object[] objects,
              int[] positions,
              Point[] previous,
              Point[] current,
              boolean nextAlso) {
            super.moved(objects, positions, previous, current, nextAlso);
            moved.addAll(
                List.of(Arrays.toString(positions), List.of(previous), List.of(current), nextAlso));
          }
        });

    assertEquals(new Point(100, 100), pipelineMeta.findTransform("mine").getLocation());
    assertEquals(new Point(400, 304), pipelineMeta.findTransform("A").getLocation());
    Point b = pipelineMeta.findTransform("B").getLocation();
    assertTrue(b.x > 400 && b.y == 304, b.toString());
    assertEquals(List.of("[1]", List.of(new Point(400, 304)), List.of(b), false), moved);
  }

  @Test
  void arrangeNeedsTransformsThatExistByThen() {
    PipelineMeta pipelineMeta = pipeline("A");
    List<PipelineEdit> edits =
        List.of(
            new ArrangeTransforms(List.of("A", "B")),
            new AddTransform("B", "Dummy", 0, 0, null, null),
            new ArrangeTransforms(List.of("A", "B")));

    List<EditCheck> checks = PipelineEditor.check(pipelineMeta, edits, null);

    assertEquals("Transform not found: B", checks.get(0).message());
    assertFalse(checks.get(2).blocked());
    HopException e =
        assertThrows(HopException.class, () -> PipelineEditor.apply(pipelineMeta, edits, null));
    assertTrue(e.getMessage().contains("Transform not found: B"), e.getMessage());
    assertEquals(1, pipelineMeta.nrTransforms());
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

  @Test
  void checkFollowsRenamesAndDeletesEarlierInTheBatch() {
    PipelineMeta pipelineMeta = pipeline("A", "B", "C", "X", "Y");
    hop(pipelineMeta, "A", "B");

    List<EditCheck> renamed =
        PipelineEditor.check(
            pipelineMeta, List.of(new RenameTransform("A", "Z"), new AddHop("A", "C", true)), null);
    assertEquals(EditCheck.ok(), renamed.get(0));
    assertEquals(EditCheck.blocked("From transform not found: A"), renamed.get(1));

    List<EditCheck> deleted =
        PipelineEditor.check(
            pipelineMeta, List.of(new DeleteTransform("X"), new AddHop("X", "Y", true)), null);
    assertEquals(EditCheck.ok(), deleted.get(0));
    assertEquals(EditCheck.blocked("From transform not found: X"), deleted.get(1));

    List<EditCheck> replaced =
        PipelineEditor.check(
            pipelineMeta,
            List.of(
                new DeleteTransform("X"),
                new AddTransform("X", "Dummy", 0, 0, null, Map.of()),
                new AddHop("X", "Y", true)),
            null);
    assertEquals(List.of(EditCheck.ok(), EditCheck.ok(), EditCheck.ok()), replaced);

    List<EditCheck> twice =
        PipelineEditor.check(
            pipelineMeta, List.of(new DeleteHop("A", "B"), new DeleteHop("A", "B")), null);
    assertEquals(EditCheck.ok(), twice.get(0));
    assertEquals(EditCheck.blocked("Hop not found"), twice.get(1));

    // The hops of a renamed transform go with it.
    List<EditCheck> hopOfRenamed =
        PipelineEditor.check(
            pipelineMeta,
            List.of(new RenameTransform("A", "Z"), new ChangeHop("Z", "B", false)),
            null);
    assertEquals(List.of(EditCheck.ok(), EditCheck.ok()), hopOfRenamed);

    // The hops of a deleted transform go with it.
    List<EditCheck> hopOfDeleted =
        PipelineEditor.check(
            pipelineMeta, List.of(new DeleteTransform("B"), new ChangeHop("A", "B", false)), null);
    assertEquals(EditCheck.blocked("Hop endpoints not found"), hopOfDeleted.get(1));
    // A transform added again under the same name has none of the old hops.
    List<EditCheck> hopOfReadded =
        PipelineEditor.check(
            pipelineMeta,
            List.of(
                new DeleteTransform("B"),
                new AddTransform("B", "Dummy", 0, 0, null, Map.of()),
                new ChangeHop("A", "B", false)),
            null);
    assertEquals(EditCheck.blocked("Hop not found"), hopOfReadded.get(2));
  }

  @Test
  void whatCheckBlocksApplyRefusesAndWhatItPassesApplies() throws Exception {
    List<List<PipelineEdit>> batches =
        List.of(
            List.of(new RenameTransform("A", "Z"), new AddHop("A", "C", true)),
            List.of(new DeleteTransform("X"), new AddHop("X", "Y", true)),
            List.of(new DeleteHop("A", "B"), new DeleteHop("A", "B")),
            List.of(
                new DeleteTransform("X"),
                new AddTransform("X", "Dummy", 0, 0, null, Map.of()),
                new AddHop("X", "Y", true)),
            List.of(new RenameTransform("A", "Z"), new AddHop("Z", "C", true)),
            // Padded names find the transform, in check and apply alike.
            List.of(
                new AddTransform(" N ", "Dummy", 0, 0, null, Map.of()),
                new AddHop("A", "N ", true),
                new RenameTransform(" N", " M "),
                new ChangeHop(" a ", "m", false)));
    for (List<PipelineEdit> batch : batches) {
      PipelineMeta pipelineMeta = pipeline("A", "B", "C", "X", "Y");
      hop(pipelineMeta, "A", "B");
      boolean blocked =
          PipelineEditor.check(pipelineMeta, batch, null).stream().anyMatch(EditCheck::blocked);
      boolean applied;
      try {
        PipelineEditor.apply(pipelineMeta, batch, null);
        applied = true;
      } catch (HopException e) {
        applied = false;
      }
      assertEquals(!blocked, applied, batch.toString());
      if (applied && batch.size() == 4) {
        assertNotNull(pipelineMeta.findTransform("M"), "the name is stored without the spaces");
        assertFalse(
            pipelineMeta
                .findPipelineHop(
                    pipelineMeta.findTransform("A"), pipelineMeta.findTransform("M"), true)
                .isEnabled());
      }
    }
  }

  @Test
  void enablingAHopThatClosesALoopIsBlocked() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B");
    hop(pipelineMeta, "A", "B");
    hop(pipelineMeta, "B", "A");
    pipelineMeta.getPipelineHop(1).setEnabled(false);

    List<EditCheck> checks =
        PipelineEditor.check(pipelineMeta, List.of(new ChangeHop("B", "A", true)), null);
    assertEquals(EditCheck.blocked("This hop would form a loop: B -> A -> B"), checks.get(0));

    assertThrows(
        HopException.class,
        () -> PipelineEditor.apply(pipelineMeta, List.of(new ChangeHop("B", "A", true)), null));
    assertFalse(pipelineMeta.getPipelineHop(1).isEnabled(), "the hop stays disabled");

    // Disabling the other hop first leaves no loop.
    List<EditCheck> swapped =
        PipelineEditor.check(
            pipelineMeta,
            List.of(new ChangeHop("A", "B", false), new ChangeHop("B", "A", true)),
            null);
    assertEquals(List.of(EditCheck.ok(), EditCheck.ok()), swapped);
  }

  @Test
  void enablingAHopThatClosesALoopIsBlockedAfterAnEarlierHopEdit() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B", "C");
    hop(pipelineMeta, "A", "B");
    hop(pipelineMeta, "B", "A");
    pipelineMeta.getPipelineHop(1).setEnabled(false);
    // The loop check of the added hop fills the previous-transform cache before the enable.
    List<PipelineEdit> batch = List.of(new AddHop("B", "C", true), new ChangeHop("B", "A", true));

    List<EditCheck> checks = PipelineEditor.check(pipelineMeta, batch, null);
    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(EditCheck.blocked("This hop would form a loop: B -> A -> B"), checks.get(1));

    assertThrows(HopException.class, () -> PipelineEditor.apply(pipelineMeta, batch, null));
    assertFalse(pipelineMeta.getPipelineHop(1).isEnabled(), "the hop stays disabled");
    assertEquals(2, pipelineMeta.nrPipelineHops(), "the added hop is rolled back");
  }

  @Test
  void aLoopThroughADisabledHopIsNoLoop() throws Exception {
    PipelineMeta pipelineMeta = pipeline("A", "B", "C");
    hop(pipelineMeta, "A", "B");
    hop(pipelineMeta, "B", "C");
    pipelineMeta.getPipelineHop(1).setEnabled(false);

    List<EditCheck> checks =
        PipelineEditor.check(pipelineMeta, List.of(new AddHop("C", "A", true)), null);
    assertEquals(EditCheck.ok(), checks.get(0));
    PipelineEditor.apply(pipelineMeta, List.of(new AddHop("C", "A", true)), null);
    assertEquals(3, pipelineMeta.nrPipelineHops());

    // A disabled hop never closes a loop.
    PipelineMeta other = pipeline("A", "B");
    hop(other, "A", "B");
    assertEquals(
        EditCheck.ok(),
        PipelineEditor.check(other, List.of(new AddHop("B", "A", false)), null).get(0));
  }

  @Test
  void propertiesThatCannotBeSetAreReported() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    ConfigurableMeta meta = new ConfigurableMeta();
    TransformMeta transform = new TransformMeta(CONFIGURABLE, "Read", meta);
    transform.setLocation(100, 100);
    pipelineMeta.addTransform(transform);
    pipelineMeta.clearChanged();

    ConfigureTransform some = new ConfigureTransform("Read", Map.of("header", "Y"));
    ConfigureTransform partly =
        new ConfigureTransform("Read", new TreeMap<>(Map.of("format", "json", "noSuchKey", "x")));
    ConfigureTransform none =
        new ConfigureTransform("Read", new TreeMap<>(Map.of("header", "maybe", "noSuchKey", "x")));
    ConfigureTransform empty = new ConfigureTransform("Read", Map.of("header", ""));

    List<EditCheck> checks =
        PipelineEditor.check(pipelineMeta, List.of(some, partly, none, empty), null);
    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(
        EditCheck.warning("These properties can't be set and are left out: noSuchKey"),
        checks.get(1));
    assertEquals(
        EditCheck.blocked("None of the properties can be set on transform Read: header, noSuchKey"),
        checks.get(2));
    assertEquals(EditCheck.blocked("No configuration parameters"), checks.get(3));

    PipelineEditor.apply(pipelineMeta, List.of(partly), null);
    assertEquals(Format.JSON, meta.getFormat());

    pipelineMeta.clearChanged();
    Recorder undo = new Recorder();
    assertThrows(
        HopException.class, () -> PipelineEditor.apply(pipelineMeta, List.of(none), null, undo));
    assertFalse(pipelineMeta.hasChanged(), "nothing was changed");
    assertEquals(List.of(), undo.records, "and nothing was recorded for undo");
    assertThrows(
        HopException.class, () -> PipelineEditor.apply(pipelineMeta, List.of(empty), null));

    AddTransform addWithBadProperties =
        new AddTransform("Other", CONFIGURABLE, 0, 0, null, Map.of("noSuchKey", "x"));
    assertTrue(
        PipelineEditor.check(pipelineMeta, List.of(addWithBadProperties), null).get(0).blocked());
    assertThrows(
        HopException.class,
        () -> PipelineEditor.apply(pipelineMeta, List.of(addWithBadProperties), null));
    assertNull(pipelineMeta.findTransform("Other"));
  }

  @Test
  void enumAndDoublePropertiesAreSet() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    ConfigurableMeta meta = new ConfigurableMeta();
    TransformMeta transform = new TransformMeta(CONFIGURABLE, "Read", meta);
    transform.setLocation(100, 100);
    pipelineMeta.addTransform(transform);

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new ConfigureTransform("Read", Map.of("format", "Comma separated", "ratio", "0.25"))),
        null);

    assertEquals(Format.CSV, meta.getFormat());
    assertEquals(0.25, meta.getRatio());
  }

  private static PipelineMeta routedPipeline() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    RoutingMeta routing = new RoutingMeta();
    routing.setTarget("Out");
    TransformMeta route = new TransformMeta(ROUTING, "Route", routing);
    route.setLocation(100, 100);
    pipelineMeta.addTransform(route);
    TransformMeta out = new TransformMeta("Dummy", "Out", new DummyMeta());
    out.setLocation(300, 100);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(route, out));
    return pipelineMeta;
  }

  @Test
  void aRenameUpdatesTheStreamsThatNameTheTransform() throws Exception {
    PipelineMeta pipelineMeta = routedPipeline();
    // As after loading: the stream points at the transform.
    pipelineMeta
        .findTransform("Route")
        .getTransform()
        .searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    List<String> heard = new ArrayList<>();
    pipelineMeta.addTransformChangeListener(
        (pipeline, oldMeta, newMeta) -> heard.add(oldMeta.getName() + "->" + newMeta.getName()));
    List<String> changed = new ArrayList<>();
    Recorder undo =
        new Recorder() {
          @Override
          public void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso) {
            super.changed(before, after, positions, nextAlso);
            for (Object object : before) {
              changed.add(((TransformMeta) object).getName());
            }
          }
        };

    PipelineEditor.apply(pipelineMeta, List.of(new RenameTransform("Out", "Output")), null, undo);

    RoutingMeta routing = (RoutingMeta) pipelineMeta.findTransform("Route").getTransform();
    assertEquals("Output", routing.getTarget());
    assertEquals(List.of("Out->Output"), heard, "listeners such as Metadata injection hear it");
    assertEquals(List.of("changed Out"), undo.records);
    assertEquals(List.of("Out", "Route"), changed, "the transform that names it is recorded too");

    // Saved and loaded again, the target is still found.
    PipelineMeta reloaded = PipelineEditor.copy(pipelineMeta, null);
    RoutingMeta reloadedRouting = (RoutingMeta) reloaded.findTransform("Route").getTransform();
    assertEquals("Output", reloadedRouting.getTarget());
    assertEquals(
        "Output",
        reloadedRouting.getTransformIOMeta().getTargetStreams().get(0).getTransformName());
  }

  @Test
  void aRenameUpdatesAStreamThatOnlyHasTheName() throws Exception {
    // A transform added in the same batch names its target, but its stream does not point at it.
    PipelineMeta pipelineMeta = pipeline("Out");

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform("Route", ROUTING, 0, 0, null, Map.of("target", "Out")),
            new RenameTransform("Out", "Output")),
        null);

    RoutingMeta routing = (RoutingMeta) pipelineMeta.findTransform("Route").getTransform();
    assertEquals("Output", routing.getTarget());
    assertEquals("Output", routing.getTransformIOMeta().getTargetStreams().get(0).getSubject());
  }
}
