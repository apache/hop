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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEdit.AddAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureWorkflow;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteParameter;
import org.apache.hop.workflow.edit.WorkflowEdit.SetParameter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * What the editor sets next to the properties of a plugin: whether the actions after an action run
 * side by side, and the description and parameters of the workflow.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class WorkflowEditorSettingsTest {
  private final IVariables variables = Variables.getADefaultVariableSpace();
  private final MemoryMetadataProvider provider = new MemoryMetadataProvider();
  private WorkflowMeta workflowMeta;

  @BeforeEach
  void setUp() throws Exception {
    workflowMeta = new WorkflowMeta();
    apply(new AddAction("Start", "SPECIAL", 100, 100, null));
  }

  private void apply(WorkflowEdit... edits) throws HopException {
    WorkflowEditor.apply(workflowMeta, List.of(edits), provider, variables);
  }

  private WorkflowMeta reloaded() throws Exception {
    return new WorkflowMeta(
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(workflowMeta.getXml(variables)), WorkflowMeta.XML_TAG),
        provider,
        variables);
  }

  private EditCheck check(WorkflowEdit... edits) {
    List<EditCheck> checks = WorkflowEditor.check(workflowMeta, List.of(edits), provider);
    return checks.get(checks.size() - 1);
  }

  private String refused(WorkflowEdit edit) throws Exception {
    EditCheck check = check(edit);
    assertTrue(check.blocked(), edit::toString);
    String before = workflowMeta.getXml(variables);
    assertThrows(HopException.class, () -> apply(edit), edit::toString);
    assertEquals(before, workflowMeta.getXml(variables));
    return check.message();
  }

  @Test
  void theActionsAfterAnActionRunSideBySide() throws Exception {
    apply(
        new ConfigureAction("Start", Map.of("parallel", "true")),
        new AddAction(
            "Nothing", "DUMMY", 200, 100, Map.of("parallel", "N", "description", "None")));
    WorkflowMeta saved = reloaded();
    assertTrue(saved.findAction("Start").isLaunchingInParallel());
    assertFalse(saved.findAction("Nothing").isLaunchingInParallel());
    assertEquals("None", saved.findAction("Nothing").getAction().getDescription());

    assertTrue(refused(new ConfigureAction("Start", Map.of("parallel", "3"))).contains("'3'"));
    EditCheck check = check(new ConfigureAction("Start", Map.of("parallel", "N", "colour", "red")));
    assertTrue(check.isWarning() && check.message().contains("colour"), check::toString);
    refused(new ConfigureAction("Start", Map.of("colour", "red")));

    Settable parallel = WorkflowEditor.actionSettings().get(0);
    assertEquals("parallel", parallel.key());
    assertFalse(parallel.description().startsWith("!"), parallel::description);
  }

  @Test
  void theWorkflowIsDescribed() throws Exception {
    WorkflowEdit edit =
        new ConfigureWorkflow(
            Map.of(
                "description", "Runs the night",
                "Extended_Description", "Every night",
                "workflow_version", "2.1",
                "modified_user", "someone"));
    EditCheck check = check(edit);
    assertTrue(check.isWarning() && check.message().contains("modified_user"), check::toString);

    apply(edit);

    WorkflowMeta saved = reloaded();
    assertEquals("Runs the night", saved.getDescription());
    assertEquals("Every night", saved.getExtendedDescription());
    assertEquals("2.1", saved.getWorkflowVersion());
    assertTrue(refused(new ConfigureWorkflow(Map.of("name", "x"))).contains("workflow_version"));
    refused(new ConfigureWorkflow(Map.of()));
    assertEquals(
        List.of("description", "extended_description", "workflow_version"),
        WorkflowEditor.workflowSettings().stream().map(Settable::key).toList());
  }

  @Test
  void parametersAreSetDescribedAndDeleted() throws Exception {
    apply(new SetParameter("REGION", "EMEA", "The region"), new SetParameter("DATE", null, null));
    apply(new SetParameter("REGION", "LATAM", null));
    WorkflowMeta saved = reloaded();
    assertEquals("LATAM", saved.getParameterDefault("REGION"));
    assertEquals("The region", saved.getParameterDescription("REGION"));

    apply(new DeleteParameter("DATE"));
    assertEquals(List.of("REGION"), Arrays.asList(reloaded().listParameters()));
    refused(new DeleteParameter("DATE"));
    refused(new SetParameter("", "x", null));

    assertThrows(
        HopException.class,
        () -> apply(new DeleteParameter("REGION"), new DeleteAction("Nowhere")));
    assertEquals(List.of("REGION"), Arrays.asList(workflowMeta.listParameters()));
    assertNull(workflowMeta.getDescription());
  }
}
