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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.HashPartitioner;
import org.apache.hop.pipeline.ModPartitioner;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit.AddHop;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ChangeHop;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigurePipeline;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteHop;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteParameter;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.RenameTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ReplaceTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.SetErrorHandling;
import org.apache.hop.pipeline.edit.PipelineEdit.SetParameter;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * What the editor sets next to the properties of a plugin: the settings every transform has, where
 * the rows go that it fails on, and the description and parameters of the pipeline.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineEditorSettingsTest {
  static final String CAN_FAIL = "PipelineEditorSettingsTestCanFail";
  static final String ONE_COPY = "PipelineEditorSettingsTestOneCopy";

  private static final String METHOD = "partitioning.method";
  private static final String SCHEMA = "partitioning.schema_name";

  /** Sends the rows it fails on to another transform, as Table output does. */
  @Transform(id = CAN_FAIL, name = "Can fail", description = "Handles errors")
  public static class CanFailMeta extends DummyMeta {
    @Override
    public boolean supportsErrorHandling() {
      return true;
    }
  }

  /** Runs in one copy only, as Group by does. */
  @Transform(id = ONE_COPY, name = "One copy", description = "Runs once")
  public static class OneCopyMeta extends DummyMeta {
    @Override
    public boolean supportsMultiCopyExecution() {
      return false;
    }
  }

  private PipelineMeta pipelineMeta;
  private MemoryMetadataProvider provider;

  @BeforeAll
  static void registerTestPlugins() throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        CanFailMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        OneCopyMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    provider = new MemoryMetadataProvider();
    PartitionSchema schema = new PartitionSchema();
    schema.setName("regions");
    provider.getSerializer(PartitionSchema.class).save(schema);
    pipelineMeta = new PipelineMeta();
    pipelineMeta.setMetadataProvider(provider);
    apply(
        new AddTransform("Write", CAN_FAIL, 100, 100, null, null),
        new AddTransform("Next", "Dummy", 250, 100, null, null),
        new AddTransform("Rejected", "Dummy", 250, 200, null, null),
        new AddHop("Write", "Next", true));
  }

  private void apply(PipelineEdit... edits) throws HopException {
    PipelineEditor.apply(pipelineMeta, List.of(edits), provider);
  }

  /** The pipeline as it is once it is saved and loaded again. */
  private PipelineMeta reloaded() throws Exception {
    String xml = pipelineMeta.getXml(Variables.getADefaultVariableSpace());
    return new PipelineMeta(
        XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), PipelineMeta.XML_TAG), provider);
  }

  private EditCheck check(PipelineEdit... edits) {
    List<EditCheck> checks = PipelineEditor.check(pipelineMeta, List.of(edits), provider);
    return checks.get(checks.size() - 1);
  }

  /** Why an edit is refused, by the check and when it is applied. */
  private String refused(PipelineEdit edit) throws Exception {
    EditCheck check = check(edit);
    assertTrue(check.blocked(), edit::toString);
    refusedWhenApplied(edit);
    return check.message();
  }

  private String refusedWhenApplied(PipelineEdit edit) throws Exception {
    String before = pipelineMeta.getXml(Variables.getADefaultVariableSpace());
    HopException e = assertThrows(HopException.class, () -> apply(edit), edit::toString);
    assertEquals(before, pipelineMeta.getXml(Variables.getADefaultVariableSpace()));
    return e.getMessage();
  }

  private static ConfigureTransform configure(String name, String... keysAndValues) {
    Map<String, String> properties = new java.util.LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      properties.put(keysAndValues[i], keysAndValues[i + 1]);
    }
    return new ConfigureTransform(name, properties);
  }

  private static PipelineHopMeta hop(PipelineMeta meta, String from, String to) {
    return meta.findPipelineHop(meta.findTransform(from), meta.findTransform(to), true);
  }

  // The settings every transform has

  @Test
  void copiesDistributionAndDescriptionAreSetWithTheProperties() throws Exception {
    apply(
        configure("Next", "copies", "4", "distribute", "false", "description", "Says nothing"),
        new AddTransform(
            "More", "Dummy", 400, 100, null, Map.of("copies", "${COPIES}", "Distribute", "Y")));

    PipelineMeta saved = reloaded();
    TransformMeta next = saved.findTransform("Next");
    assertEquals("4", next.getCopiesString());
    assertFalse(next.isDistributes());
    assertEquals("Says nothing", next.getDescription());
    assertEquals("${COPIES}", saved.findTransform("More").getCopiesString());
    assertTrue(saved.findTransform("More").isDistributes());
  }

  @Test
  void aSettingThatDoesntTakeItsValueIsRefused() throws Exception {
    for (String copies : List.of("0", "-1", "two", "1.5", "1234567")) {
      assertTrue(refused(configure("Next", "copies", copies)).contains("'" + copies + "'"));
    }
    assertTrue(refused(configure("Next", "distribute", "maybe")).contains("distribute"));

    apply(new AddTransform("Group", ONE_COPY, 400, 100, null, Map.of("copies", "1")));
    assertTrue(refused(configure("Group", "copies", "2")).contains("Only one copy"));
    assertEquals("1", pipelineMeta.findTransform("Group").getCopiesString());
  }

  @Test
  void aTransformIsPartitioned() throws Exception {
    assertFalse(check(configure("Next", METHOD, "mirror", SCHEMA, "regions")).blocked());
    apply(
        configure("Next", METHOD, "mirror", SCHEMA, "regions"),
        configure(
            "Write", METHOD, "ModPartitioner", SCHEMA, "regions", "partitioning.field_name", "id"),
        configure(
            "Rejected",
            METHOD,
            HashPartitioner.ID,
            SCHEMA,
            "regions",
            "partitioning.fields",
            "[{\"name\":\"region\"}]"));

    PipelineMeta saved = reloaded();
    assertTrue(saved.findTransform("Next").getTransformPartitioningMeta().isMethodMirror());
    assertEquals(
        "regions",
        saved.findTransform("Next").getTransformPartitioningMeta().getPartitionSchema().getName());
    ModPartitioner mod =
        (ModPartitioner)
            saved.findTransform("Write").getTransformPartitioningMeta().getPartitioner();
    assertEquals("id", mod.getFieldName());
    HashPartitioner hash =
        (HashPartitioner)
            saved.findTransform("Rejected").getTransformPartitioningMeta().getPartitioner();
    assertEquals("region", hash.getFields().get(0).getName());

    // The method and the schema it has go for a later change, and none takes them away
    PipelineEdit other = configure("Write", "partitioning.field_name", "region_id");
    assertFalse(check(other).blocked());
    apply(other, configure("Next", METHOD, "none"));
    saved = reloaded();
    mod =
        (ModPartitioner)
            saved.findTransform("Write").getTransformPartitioningMeta().getPartitioner();
    assertEquals("region_id", mod.getFieldName());
    assertFalse(saved.findTransform("Next").isPartitioned());
  }

  @Test
  void partitioningThatHopWouldLeaveOutIsRefused() throws Exception {
    // Hop takes a method it doesn't know as none, and makes up the partitions without a schema
    String message = refused(configure("Next", METHOD, "hash", SCHEMA, "regions"));
    assertTrue(message.contains(HashPartitioner.ID), message);
    message = refused(configure("Next", METHOD, "Mirror", SCHEMA, "nowhere"));
    assertTrue(message.contains("'nowhere'"), message);
    message = refusedWhenApplied(configure("Next", METHOD, "Mirror"));
    assertTrue(message.contains(SCHEMA), message);
    message =
        refused(configure("Next", METHOD, "Mirror", SCHEMA, "regions", "partitioning.x", "1"));
    assertTrue(message.contains("partitioning.x"), message);
    message = refusedWhenApplied(configure("Next", "partitioning.field_name", "id"));
    assertTrue(message.contains(METHOD), message);
  }

  @Test
  void aKeyThatIsNoSettingEitherIsLeftOutWithAWarning() throws Exception {
    PipelineEdit edit = configure("Next", "copies", "2", "colour", "red");
    EditCheck check = check(edit);
    assertTrue(check.isWarning(), check::toString);
    assertTrue(check.message().contains("colour"), check::message);
    assertFalse(check.message().contains("copies"), check::message);
    apply(edit);
    assertEquals("2", pipelineMeta.findTransform("Next").getCopiesString());
    assertTrue(refused(configure("Next", "colour", "red")).contains("colour"));
  }

  @Test
  void theSettingsAreListed() {
    Map<String, Settable> settings =
        PipelineEditor.transformSettings().stream()
            .collect(Collectors.toMap(Settable::key, setting -> setting));
    assertEquals("1", settings.get("copies").defaultValue());
    assertEquals(true, settings.get("distribute").defaultValue());
    List<String> methods = settings.get(METHOD).values();
    assertTrue(methods.containsAll(List.of("none", "Mirror", "ModPartitioner")), methods::toString);
    assertTrue(
        settings.get("partitioning.field_name").description().contains("ModPartitioner"),
        settings::toString);
    for (Settable setting : settings.values()) {
      assertNotNull(setting.description(), setting::key);
      assertFalse(setting.description().startsWith("!"), setting::description);
    }
    assertEquals(
        List.of(
            "capture_transform_performance",
            "description",
            "extended_description",
            "pipeline_version",
            "transform_performance_capturing_delay",
            "transform_performance_capturing_size_limit"),
        PipelineEditor.pipelineSettings().stream().map(Settable::key).toList());
    assertEquals(
        List.of(
            "codes_valuename",
            "descriptions_valuename",
            "fields_valuename",
            "max_errors",
            "max_pct_errors",
            "min_pct_rows",
            "nr_valuename"),
        PipelineEditor.errorHandlingSettings().stream().map(Settable::key).toList());
  }

  // Error handling

  @Test
  void theRowsATransformFailsOnGoToAnother() throws Exception {
    apply(new SetErrorHandling("Write", "Rejected", Map.of("max_errors", "100")));

    PipelineMeta saved = reloaded();
    TransformMeta write = saved.findTransform("Write");
    assertTrue(write.isDoingErrorHandling());
    TransformErrorMeta errorMeta = write.getTransformErrorMeta();
    assertEquals("Rejected", errorMeta.getTargetTransform().getName());
    assertEquals("100", errorMeta.getMaxErrors());
    // The fields that tell what went wrong, as Hop GUI names them
    assertEquals(TransformErrorMeta.FIELD_ERROR_ROW, errorMeta.getNrErrorsValueName());
    assertEquals(
        TransformErrorMeta.FIELD_ERROR_DESCRIPTION, errorMeta.getErrorDescriptionsValueName());
    assertTrue(hop(saved, "Write", "Rejected").isEnabled());

    // Later changes keep what they don't name
    apply(
        new SetErrorHandling(
            "Write", "Rejected", Map.of("max_errors", "5", "descriptions_valuename", "why")));
    errorMeta = reloaded().findTransform("Write").getTransformErrorMeta();
    assertEquals("5", errorMeta.getMaxErrors());
    assertEquals("why", errorMeta.getErrorDescriptionsValueName());
    assertEquals(TransformErrorMeta.FIELD_ERROR_ROW, errorMeta.getNrErrorsValueName());
    assertEquals(2, pipelineMeta.nrPipelineHops());
  }

  @Test
  void anotherTargetTakesTheHopToTheFirstAway() throws Exception {
    apply(
        new SetErrorHandling("Write", "Rejected", Map.of("max_errors", "100")),
        new AddTransform("Log", "Dummy", 250, 300, null, null));
    PipelineEdit edit = new SetErrorHandling("Write", "Log", null);
    EditCheck check = check(edit);
    assertTrue(check.isWarning(), check::toString);
    assertTrue(check.message().contains("Rejected"), check::message);

    apply(edit);

    // Left in place, the hop to Rejected would get the rows that didn't fail
    PipelineMeta saved = reloaded();
    assertNull(hop(saved, "Write", "Rejected"));
    TransformErrorMeta errorMeta = saved.findTransform("Write").getTransformErrorMeta();
    assertEquals("Log", errorMeta.getTargetTransform().getName());
    assertEquals("100", errorMeta.getMaxErrors());
  }

  @Test
  void aHopThatIsThereIsUsedAndEnabled() throws Exception {
    apply(new AddHop("Write", "Rejected", false));
    apply(new SetErrorHandling("Write", "Rejected", null));
    PipelineMeta saved = reloaded();
    assertEquals(2, saved.nrPipelineHops());
    assertTrue(hop(saved, "Write", "Rejected").isEnabled());
    assertTrue(saved.findTransform("Write").isDoingErrorHandling());

    apply(new ChangeHop("Write", "Rejected", false));
    assertFalse(pipelineMeta.findTransform("Write").isDoingErrorHandling());
    assertFalse(reloaded().findTransform("Write").isDoingErrorHandling());
  }

  @Test
  void aHopThatHadAllRowsGivesAWarning() throws Exception {
    EditCheck check = check(new SetErrorHandling("Write", "Next", null));
    assertTrue(check.isWarning(), check::toString);
    assertTrue(check.message().contains("from Write to Next"), check::message);

    apply(new SetErrorHandling("Write", "Rejected", null));
    assertEquals(
        EditCheck.ok(),
        check(new SetErrorHandling("Write", "Rejected", Map.of("max_errors", "${MOST}"))));
  }

  @Test
  void errorHandlingThatCantWorkIsRefused() throws Exception {
    assertTrue(refusedWhenApplied(new SetErrorHandling("Next", "Rejected", null)).contains("Next"));
    refused(new SetErrorHandling("Write", "Write", null));
    refused(new SetErrorHandling("Write", "Nowhere", null));
    refused(new SetErrorHandling("Nowhere", "Write", null));
    String message =
        refused(
            new SetErrorHandling("Write", "Rejected", Map.of("maximum", "1", "is_enabled", "N")));
    assertTrue(message.contains("max_errors"), message);
    // Hop doesn't start a pipeline with one of these
    for (String limit : List.of("many", "-1", "2.5")) {
      message = refused(new SetErrorHandling("Write", "Rejected", Map.of("max_errors", limit)));
      assertTrue(message.contains("max_errors takes a whole number"), message);
    }
    apply(
        new AddTransform("Before", "Dummy", 0, 100, null, null),
        new AddHop("Before", "Write", true));
    message = refused(new SetErrorHandling("Write", "Before", null));
    assertTrue(message.contains("Before"), message);
  }

  @Test
  void deletingItsHopTakesTheErrorHandlingAway() throws Exception {
    apply(new SetErrorHandling("Write", "Rejected", null));
    apply(new DeleteHop("Write", "Next"));
    assertTrue(reloaded().findTransform("Write").isDoingErrorHandling());

    apply(new DeleteHop("Write", "Rejected"));
    assertNull(reloaded().findTransform("Write").getTransformErrorMeta());
  }

  /** Without it, the hop would send the rows that didn't fail to where the failed ones went. */
  @Test
  void replacingATransformKeepsItsErrorHandling() throws Exception {
    apply(new SetErrorHandling("Write", "Rejected", Map.of("max_errors", "100")));
    String xml =
        "<transform><name>any</name><type>" + CAN_FAIL + "</type><copies>3</copies></transform>";

    apply(new ReplaceTransform("Write", xml));

    TransformMeta write = reloaded().findTransform("Write");
    assertEquals("3", write.getCopiesString());
    assertTrue(write.isDoingErrorHandling());
    assertEquals("100", write.getTransformErrorMeta().getMaxErrors());
  }

  @Test
  void theCheckFollowsErrorHandlingThroughABatch() throws Exception {
    apply(new SetErrorHandling("Write", "Rejected", null));
    // Renamed: the hop to the new name is the one that goes
    EditCheck check =
        check(
            new RenameTransform("Rejected", "Bad rows"),
            new RenameTransform("Write", "Load"),
            new SetErrorHandling("Load", "Next", null));
    assertTrue(check.isWarning() && check.message().contains("Bad rows"), check::toString);
    // Deleted: there is nothing left to replace
    check = check(new DeleteTransform("Rejected"), new SetErrorHandling("Write", "Next", null));
    assertFalse(check.message().contains("Rejected"), check::message);
    apply(new DeleteTransform("Rejected"), new SetErrorHandling("Write", "Next", null));
    assertEquals(1, reloaded().nrPipelineHops());
  }

  // The pipeline itself

  @Test
  void parametersAreSetDescribedAndDeleted() throws Exception {
    apply(
        new SetParameter("REGION", "EMEA", "The region to load"),
        new SetParameter(" DATE ", null, null));
    PipelineMeta saved = reloaded();
    assertEquals("EMEA", saved.getParameterDefault("REGION"));
    assertEquals("The region to load", saved.getParameterDescription("REGION"));
    assertEquals(2, saved.listParameters().length);

    apply(new SetParameter("REGION", "LATAM", null), new SetParameter("DATE", null, "The day"));
    saved = reloaded();
    assertEquals("LATAM", saved.getParameterDefault("REGION"));
    assertEquals("The region to load", saved.getParameterDescription("REGION"));
    assertEquals("The day", saved.getParameterDescription("DATE"));

    apply(new SetParameter("REGION", "", null), new SetParameter("DATE", null, ""));
    saved = reloaded();
    assertEquals("", saved.getParameterDefault("REGION"));
    assertEquals("The region to load", saved.getParameterDescription("REGION"));
    assertEquals("", saved.getParameterDescription("DATE"));

    apply(new DeleteParameter("DATE"));
    assertEquals(List.of("REGION"), Arrays.asList(reloaded().listParameters()));
    assertTrue(refused(new DeleteParameter("DATE")).contains("DATE"));
    // Case matters, as when the pipeline runs
    refused(new DeleteParameter("region"));
    refused(new SetParameter(" ", "x", null));
    assertFalse(check(new SetParameter("NEW", null, null), new DeleteParameter("NEW")).blocked());
  }

  @Test
  void thePipelineIsDescribed() throws Exception {
    PipelineEdit edit =
        new ConfigurePipeline(
            Map.of(
                "description", "Loads the sales",
                "extended_description", "Every night",
                "pipeline_version", "2.1",
                "created_user", "someone"));
    EditCheck check = check(edit);
    assertTrue(check.isWarning() && check.message().contains("created_user"), check::toString);

    apply(edit);

    PipelineMeta saved = reloaded();
    assertEquals("Loads the sales", saved.getDescription());
    assertEquals("Every night", saved.getExtendedDescription());
    assertEquals("2.1", saved.getPipelineVersion());
    assertEquals("-", saved.getCreatedUser());
    assertTrue(refused(new ConfigurePipeline(Map.of("name", "x"))).contains("description"));
    refused(new ConfigurePipeline(Map.of()));
    assertTrue(pipelineMeta.hasChanged());
  }

  @Test
  void aBatchThatFailsTakesTheParametersBack() throws Exception {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                apply(
                    new SetParameter("REGION", "EMEA", null),
                    new ConfigurePipeline(Map.of("description", "Loads the sales")),
                    new DeleteTransform("Nowhere")));
    assertTrue(e.getMessage().contains("Nowhere"), e::getMessage);
    assertEquals(0, pipelineMeta.listParameters().length);
    assertNull(pipelineMeta.getDescription());
  }
}
