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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.w3c.dom.Node;

/**
 * How the editor sets the properties of a transform: from the XML of an added transform, from the
 * properties of an edit, and what it leaves alone, such as a list property.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineEditorPropertiesTest {

  static final String WITH_LIST = "PipelineEditorPropertiesTestWithList";

  /** A transform plugin with a list property, as the field list of many transforms. */
  @Transform(id = WITH_LIST, name = "With a list", description = "A transform with a list")
  @Getter
  @Setter
  public static class WithListMeta extends DummyMeta {
    @HopMetadataProperty private boolean header;

    @HopMetadataProperty private double ratio;

    @HopMetadataProperty(groupKey = "fields", key = "field")
    private List<Field> fields = new ArrayList<>();

    /** Read the properties from the XML, as a transform without loadXml of its own does. */
    @Override
    public void loadXml(Node transformNode, IHopMetadataProvider metadataProvider)
        throws HopXmlException {
      XmlMetadataUtil.deSerializeFromXml(transformNode, getClass(), this, metadataProvider);
    }
  }

  @Getter
  @Setter
  public static class Field {
    @HopMetadataProperty private String name;

    public Field() {}

    public Field(String name) {
      this.name = name;
    }
  }

  @BeforeAll
  static void registerTestPlugins() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            WithListMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  /** A transform with a header, a ratio of 0.5 and the fields id and name, as XML. */
  private static String withListXml(String name) throws HopException {
    WithListMeta meta = new WithListMeta();
    meta.setHeader(true);
    meta.setRatio(0.5);
    meta.getFields().add(new Field("id"));
    meta.getFields().add(new Field("name"));
    TransformMeta transform = new TransformMeta(WITH_LIST, name, meta);
    transform.setLocation(new Point(10, 10));
    return transform.getXml();
  }

  private static PipelineMeta pipelineWithList() throws HopException {
    PipelineMeta pipelineMeta = new PipelineMeta();
    PipelineEditor.apply(
        pipelineMeta,
        List.of(new AddTransform("Read", WITH_LIST, 100, 100, withListXml("Other"), Map.of())),
        null);
    pipelineMeta.clearChanged();
    return pipelineMeta;
  }

  private static WithListMeta meta(PipelineMeta pipelineMeta, String name) {
    return (WithListMeta) pipelineMeta.findTransform(name).getTransform();
  }

  private static List<String> fieldNames(WithListMeta meta) {
    return meta.getFields().stream().map(Field::getName).toList();
  }

  @Test
  void anAddedTransformWithXmlIsCheckedBeforeItIsApplied() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    String unknownPlugin = withListXml("Other").replace(WITH_LIST, "NoSuchPlugin");

    List<EditCheck> checks =
        PipelineEditor.check(
            pipelineMeta,
            List.of(
                new AddTransform("Copy", WITH_LIST, 300, 100, withListXml("Other"), Map.of()),
                new AddTransform("Broken", "Dummy", 300, 200, "<transform><name>", Map.of()),
                new AddTransform("Unknown", "Dummy", 300, 300, unknownPlugin, Map.of())),
            null);

    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(EditCheck.blocked("Invalid transform XML"), checks.get(1));
    assertEquals(EditCheck.blocked("Unknown transform plugin: NoSuchPlugin"), checks.get(2));
    assertEquals(0, pipelineMeta.nrTransforms(), "a check changes nothing");

    assertThrows(
        HopException.class,
        () ->
            PipelineEditor.apply(
                pipelineMeta,
                List.of(new AddTransform("Broken", "Dummy", 0, 0, "<transform><name>", Map.of())),
                null));
    assertEquals(0, pipelineMeta.nrTransforms());
    assertFalse(pipelineMeta.hasChanged());
  }

  @Test
  void anAddedTransformTakesTheSettingsOfItsXmlThenItsPropertiesOnTop() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform(
                "Copy", WITH_LIST, 300, 100, withListXml("Other"), Map.of("ratio", "0.75"))),
        null);

    TransformMeta copy = pipelineMeta.findTransform("Copy");
    assertEquals(WITH_LIST, copy.getTransformPluginId());
    assertEquals(new Point(300, 100), copy.getLocation(), "the place of the edit, not the XML's");
    WithListMeta meta = meta(pipelineMeta, "Copy");
    assertTrue(meta.isHeader(), "from the XML");
    assertEquals(0.75, meta.getRatio(), "the property wins over the XML");
    assertEquals(List.of("id", "name"), fieldNames(meta), "the list of the XML");
  }

  @Test
  void configureLeavesTheListAloneWhenItNamesOtherProperties() throws Exception {
    PipelineMeta pipelineMeta = pipelineWithList();

    PipelineEditor.apply(
        pipelineMeta, List.of(new ConfigureTransform("Read", Map.of("header", "N"))), null);

    WithListMeta meta = meta(pipelineMeta, "Read");
    assertFalse(meta.isHeader());
    assertEquals(0.5, meta.getRatio());
    assertEquals(List.of("id", "name"), fieldNames(meta));
  }

  @Test
  void aListPropertyIsNotSetFromAValueThatIsNotAJsonArray() throws Exception {
    PipelineMeta pipelineMeta = pipelineWithList();
    ConfigureTransform listOnly = new ConfigureTransform("Read", Map.of("fields", "id, name, x"));
    ConfigureTransform withOther =
        new ConfigureTransform("Read", new TreeMap<>(Map.of("fields", "id", "ratio", "0.25")));

    List<EditCheck> checks = PipelineEditor.check(pipelineMeta, List.of(listOnly, withOther), null);

    assertEquals(
        EditCheck.blocked("None of the properties can be set on transform Read: fields"),
        checks.get(0));
    assertEquals(
        EditCheck.warning("These properties can't be set and are left out: fields"), checks.get(1));
    assertThrows(
        HopException.class, () -> PipelineEditor.apply(pipelineMeta, List.of(listOnly), null));
    assertFalse(pipelineMeta.hasChanged());

    PipelineEditor.apply(pipelineMeta, List.of(withOther), null);
    WithListMeta meta = meta(pipelineMeta, "Read");
    assertEquals(0.25, meta.getRatio());
    assertEquals(List.of("id", "name"), fieldNames(meta), "the list is left as it was");
  }

  @Test
  void aListPropertyIsSetFromAJsonArrayThatReplacesTheList() throws Exception {
    PipelineMeta pipelineMeta = pipelineWithList();
    ConfigureTransform configure =
        new ConfigureTransform("Read", Map.of("fields", "[{\"name\": \"a\"}, {\"name\": \"b\"}]"));

    assertEquals(
        List.of(EditCheck.ok()), PipelineEditor.check(pipelineMeta, List.of(configure), null));
    PipelineEditor.apply(pipelineMeta, List.of(configure), null);

    WithListMeta meta = meta(pipelineMeta, "Read");
    assertEquals(List.of("a", "b"), fieldNames(meta));
    assertTrue(meta.isHeader(), "the other properties stay");
    assertEquals(0.5, meta.getRatio());
    assertTrue(pipelineMeta.hasChanged());
  }

  @Test
  void anAddedTransformTakesAListPropertyOnTopOfItsXml() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new AddTransform(
                "Copy",
                WITH_LIST,
                300,
                100,
                withListXml("Other"),
                Map.of("fields", "[{\"name\": \"c\"}]"))),
        null);

    WithListMeta meta = meta(pipelineMeta, "Copy");
    assertTrue(meta.isHeader(), "from the XML");
    assertEquals(List.of("c"), fieldNames(meta), "the list of the property");
  }

  @Test
  void anAddedTransformRefusesTheXmlOfAnotherPlugin() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    AddTransform add = new AddTransform("Copy", "Dummy", 300, 100, withListXml("Other"), Map.of());

    assertEquals(
        EditCheck.blocked("The XML is of transform plugin " + WITH_LIST + ", not Dummy"),
        PipelineEditor.check(pipelineMeta, List.of(add), null).get(0));
    assertThrows(HopException.class, () -> PipelineEditor.apply(pipelineMeta, List.of(add), null));
    assertEquals(0, pipelineMeta.nrTransforms());
  }
}
