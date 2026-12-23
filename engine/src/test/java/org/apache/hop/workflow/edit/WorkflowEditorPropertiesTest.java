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

package org.apache.hop.workflow.edit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.edit.WorkflowEdit.AddAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureAction;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.w3c.dom.Node;

/**
 * How the editor sets the properties of an action: the check tries them on an action of the plugin,
 * apply sets them, and a list property is left alone.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class WorkflowEditorPropertiesTest {

  static final String CONFIGURABLE = "WorkflowEditorPropertiesTestConfigurable";

  /** An action plugin with properties to configure, a list among them. */
  @Action(id = CONFIGURABLE, name = "Configurable", description = "An action to configure")
  @Getter
  @Setter
  public static class ConfigurableTestAction extends ActionDummy {
    @HopMetadataProperty private boolean failIfEmpty;

    @HopMetadataProperty private String folder;

    @HopMetadataProperty(groupKey = "fields", key = "field")
    private List<String> fields;

    /** Read the properties from the XML too, as an action without loadXml of its own does. */
    @Override
    public void loadXml(
        Node actionNode, IHopMetadataProvider metadataProvider, IVariables variables)
        throws HopXmlException {
      super.loadXml(actionNode, metadataProvider, variables);
      XmlMetadataUtil.deSerializeFromXml(actionNode, getClass(), this, metadataProvider);
    }
  }

  @BeforeAll
  static void registerTestPlugins() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            ConfigurableTestAction.class.getName(), ActionPluginType.class, Action.class);
  }

  private static WorkflowMeta workflowWithConfigurable() throws HopException {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    ActionMeta action = WorkflowEditor.newActionMeta(CONFIGURABLE, "Copy");
    action.setLocation(100, 100);
    workflowMeta.addAction(action);
    workflowMeta.clearChanged();
    return workflowMeta;
  }

  private static ConfigurableTestAction action(WorkflowMeta workflowMeta, String name) {
    return (ConfigurableTestAction) workflowMeta.findAction(name).getAction();
  }

  @Test
  void aConfigureIsCheckedOnAnActionOfThePlugin() throws Exception {
    WorkflowMeta workflowMeta = workflowWithConfigurable();
    ConfigureAction some = new ConfigureAction("Copy", Map.of("failIfEmpty", "Y"));
    ConfigureAction partly =
        new ConfigureAction("Copy", new TreeMap<>(Map.of("folder", "${OUT}", "noSuchKey", "x")));
    ConfigureAction none =
        new ConfigureAction(
            "Copy", new TreeMap<>(Map.of("failIfEmpty", "maybe", "noSuchKey", "x")));
    ConfigureAction empty = new ConfigureAction("Copy", Map.of("folder", ""));
    ConfigureAction missing = new ConfigureAction("Nope", Map.of("folder", "x"));

    List<EditCheck> checks =
        WorkflowEditor.check(workflowMeta, List.of(some, partly, none, empty, missing), null);

    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(
        EditCheck.warning("These properties can't be set and are left out: noSuchKey"),
        checks.get(1));
    assertEquals(
        EditCheck.blocked(
            "None of the properties can be set on action Copy: failIfEmpty, noSuchKey"),
        checks.get(2));
    assertEquals(EditCheck.blocked("No configuration parameters"), checks.get(3));
    assertEquals(EditCheck.blocked("Action not found: Nope"), checks.get(4));
    assertFalse(workflowMeta.hasChanged(), "a check changes nothing");
  }

  @Test
  void applyingAConfigureSetsWhatCanBeSetAndRefusesWhatCant() throws Exception {
    WorkflowMeta workflowMeta = workflowWithConfigurable();

    WorkflowEditor.apply(
        workflowMeta,
        List.of(
            new ConfigureAction(
                "Copy", new TreeMap<>(Map.of("folder", "${OUT}", "noSuchKey", "x")))),
        null,
        null);
    assertEquals("${OUT}", action(workflowMeta, "Copy").getFolder());

    workflowMeta.clearChanged();
    assertThrows(
        HopException.class,
        () ->
            WorkflowEditor.apply(
                workflowMeta,
                List.of(new ConfigureAction("Copy", Map.of("folder", ""))),
                null,
                null));
    assertFalse(workflowMeta.hasChanged());
    assertEquals("${OUT}", action(workflowMeta, "Copy").getFolder());
  }

  @Test
  void anAddedActionGetsItsProperties() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    AddAction add =
        new AddAction(
            "Check", CONFIGURABLE, 250, 100, Map.of("failIfEmpty", "Y", "folder", "${OUT}"));
    AddAction partly =
        new AddAction(
            "Other",
            CONFIGURABLE,
            250,
            200,
            new TreeMap<>(Map.of("folder", "x", "noSuchKey", "x")));

    List<EditCheck> checks = WorkflowEditor.check(workflowMeta, List.of(add, partly), null);
    assertEquals(EditCheck.ok(), checks.get(0));
    assertEquals(
        EditCheck.warning("These properties can't be set and are left out: noSuchKey"),
        checks.get(1));

    WorkflowEditor.apply(workflowMeta, List.of(add, partly), null, null);
    ConfigurableTestAction check = action(workflowMeta, "Check");
    assertTrue(check.isFailIfEmpty());
    assertEquals("${OUT}", check.getFolder());
    assertEquals(new Point(250, 100), workflowMeta.findAction("Check").getLocation());
    assertEquals("x", action(workflowMeta, "Other").getFolder());
  }

  @Test
  void anAddedActionNeedsAPluginIdAndAName() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();

    List<EditCheck> checks =
        WorkflowEditor.check(
            workflowMeta,
            List.of(
                new AddAction("Check", "", 0, 0, Map.of()),
                new AddAction("", "DUMMY", 0, 0, Map.of()),
                new AddAction("Check", "NO_SUCH_ACTION", 0, 0, Map.of())),
            null);

    assertEquals(EditCheck.blocked("An action plugin ID is required"), checks.get(0));
    assertEquals(EditCheck.blocked("An action name is required"), checks.get(1));
    assertEquals(EditCheck.blocked("Unknown action plugin: NO_SUCH_ACTION"), checks.get(2));
  }

  @Test
  void aListPropertyIsNotSetFromAValueThatIsNotAJsonArray() throws Exception {
    WorkflowMeta workflowMeta = workflowWithConfigurable();
    ConfigureAction listOnly = new ConfigureAction("Copy", Map.of("fields", "id, name"));

    assertEquals(
        EditCheck.blocked("None of the properties can be set on action Copy: fields"),
        WorkflowEditor.check(workflowMeta, List.of(listOnly), null).get(0));
    assertThrows(
        HopException.class,
        () -> WorkflowEditor.apply(workflowMeta, List.of(listOnly), null, null));
    assertNull(action(workflowMeta, "Copy").getFields());
    assertFalse(workflowMeta.hasChanged());
  }

  @Test
  void aListPropertyIsSetFromAJsonArray() throws Exception {
    WorkflowMeta workflowMeta = workflowWithConfigurable();
    ConfigureAction configure = new ConfigureAction("Copy", Map.of("fields", "[\"id\", \"name\"]"));

    assertEquals(
        List.of(EditCheck.ok()), WorkflowEditor.check(workflowMeta, List.of(configure), null));
    WorkflowEditor.apply(workflowMeta, List.of(configure), null, null);

    assertEquals(List.of("id", "name"), action(workflowMeta, "Copy").getFields());
    assertTrue(workflowMeta.hasChanged());
  }

  /** The XML of a configurable action named Other, failing if empty, with the fields a and b. */
  private static String configurableXml() throws HopException {
    ActionMeta actionMeta = WorkflowEditor.newActionMeta(CONFIGURABLE, "Other");
    ConfigurableTestAction action = (ConfigurableTestAction) actionMeta.getAction();
    action.setFailIfEmpty(true);
    action.setFolder("in");
    action.setFields(new ArrayList<>(List.of("a", "b")));
    actionMeta.setLocation(10, 10);
    return actionMeta.getXml();
  }

  @Test
  void anAddedActionTakesTheSettingsOfItsXmlThenItsPropertiesOnTop() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    AddAction add =
        new AddAction("Copy", CONFIGURABLE, 300, 100, configurableXml(), Map.of("folder", "out"));

    assertEquals(List.of(EditCheck.ok()), WorkflowEditor.check(workflowMeta, List.of(add), null));
    WorkflowEditor.apply(workflowMeta, List.of(add), null, null);

    ActionMeta copy = workflowMeta.findAction("Copy");
    assertEquals(CONFIGURABLE, copy.getAction().getPluginId());
    assertEquals(new Point(300, 100), copy.getLocation(), "the place of the edit, not the XML's");
    assertNull(workflowMeta.findAction("Other"), "the name of the edit, not the XML's");
    ConfigurableTestAction action = action(workflowMeta, "Copy");
    assertTrue(action.isFailIfEmpty(), "from the XML");
    assertEquals(List.of("a", "b"), action.getFields(), "from the XML");
    assertEquals("out", action.getFolder(), "the property wins over the XML");
  }

  @Test
  void theXmlOfAnAddedActionIsCheckedBeforeItIsApplied() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    String xml = configurableXml();
    AddAction otherPlugin = new AddAction("Copy", "DUMMY", 300, 100, xml, Map.of());
    AddAction broken = new AddAction("Broken", CONFIGURABLE, 300, 200, "<action><name>", Map.of());
    AddAction unknown =
        new AddAction(
            "Unknown",
            CONFIGURABLE,
            300,
            300,
            xml.replace(CONFIGURABLE, "NO_SUCH_ACTION"),
            Map.of());

    List<EditCheck> checks =
        WorkflowEditor.check(workflowMeta, List.of(otherPlugin, broken, unknown), null);

    assertEquals(
        EditCheck.blocked("The XML is of action plugin " + CONFIGURABLE + ", not DUMMY"),
        checks.get(0));
    assertEquals(EditCheck.blocked("Invalid action XML"), checks.get(1));
    assertEquals(EditCheck.blocked("Unknown action plugin: NO_SUCH_ACTION"), checks.get(2));
    for (AddAction add : List.of(otherPlugin, broken)) {
      assertThrows(
          HopException.class, () -> WorkflowEditor.apply(workflowMeta, List.of(add), null, null));
    }
    assertEquals(0, workflowMeta.nrActions());
    assertFalse(workflowMeta.hasChanged());
  }
}
