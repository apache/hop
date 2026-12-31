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

package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.junit.jupiter.api.Test;

class McpEditsTest {

  private static List<Object> json(String json) throws Exception {
    return new ObjectMapper().readValue(json, List.class);
  }

  @Test
  void everyPipelineOperation() throws Exception {
    List<PipelineEdit> edits =
        McpEdits.pipelineEdits(
            json(
                """
                [{"op": "add_transform", "name": "a", "pluginId": "Dummy", "x": 1, "y": 2,
                  "properties": {"limit": 10, "lazy": true, "file.name": "x"}},
                 {"op": "delete_transform", "name": "b"},
                 {"op": "rename_transform", "name": "a", "newName": "c"},
                 {"op": "configure_transform", "name": "c", "properties": {"k": "v"}},
                 {"op": "replace_transform", "name": "c", "transformXml": "<transform/>"},
                 {"op": "move_transform", "name": "c", "x": 3, "y": 4},
                 {"op": "arrange_transforms"},
                 {"op": "arrange_transforms", "names": ["c", "d"]},
                 {"op": "add_hop", "from": "c", "to": "d"},
                 {"op": "delete_hop", "from": "c", "to": "d"},
                 {"op": "change_hop", "from": "c", "to": "d", "enabled": false},
                 {"op": "set_error_handling", "name": "c", "to": "e", "properties": {"max_errors": 9}},
                 {"op": "set_error_handling", "name": "c", "to": "e"},
                 {"op": "configure_pipeline", "properties": {"description": "p"}},
                 {"op": "set_parameter", "name": "P", "defaultValue": "1", "description": "q"},
                 {"op": "delete_parameter", "name": "P"},
                 {"op": "add_note", "text": "n", "x": 5, "y": 6, "width": 7}]
                """));

    assertEquals(
        List.<PipelineEdit>of(
            new PipelineEdit.AddTransform(
                "a", "Dummy", 1, 2, null, Map.of("limit", "10", "lazy", "true", "file.name", "x")),
            new PipelineEdit.DeleteTransform("b"),
            new PipelineEdit.RenameTransform("a", "c"),
            new PipelineEdit.ConfigureTransform("c", Map.of("k", "v")),
            new PipelineEdit.ReplaceTransform("c", "<transform/>"),
            new PipelineEdit.SetTransformLocation("c", 3, 4),
            new PipelineEdit.ArrangeTransforms(List.of()),
            new PipelineEdit.ArrangeTransforms(List.of("c", "d")),
            new PipelineEdit.AddHop("c", "d", true),
            new PipelineEdit.DeleteHop("c", "d"),
            new PipelineEdit.ChangeHop("c", "d", false),
            new PipelineEdit.SetErrorHandling("c", "e", Map.of("max_errors", "9")),
            new PipelineEdit.SetErrorHandling("c", "e", null),
            new PipelineEdit.ConfigurePipeline(Map.of("description", "p")),
            new PipelineEdit.SetParameter("P", "1", "q"),
            new PipelineEdit.DeleteParameter("P"),
            new PipelineEdit.AddNote("n", 5, 6, 7, null)),
        edits);
  }

  @Test
  void everyWorkflowOperation() throws Exception {
    List<WorkflowEdit> edits =
        McpEdits.workflowEdits(
            json(
                """
                [{"op": "add_action", "name": "a", "pluginId": "DUMMY", "x": 1, "y": 2},
                 {"op": "delete_action", "name": "b"},
                 {"op": "rename_action", "name": "a", "newName": "c"},
                 {"op": "configure_action", "name": "c", "properties": {"k": "v"}},
                 {"op": "replace_action", "name": "c", "actionXml": "<action/>"},
                 {"op": "move_action", "name": "c", "x": 3, "y": 4},
                 {"op": "arrange_actions"},
                 {"op": "arrange_actions", "names": ["c"]},
                 {"op": "add_hop", "from": "c", "to": "d"},
                 {"op": "add_hop", "from": "c", "to": "e", "evaluation": false},
                 {"op": "delete_hop", "from": "c", "to": "d"},
                 {"op": "change_hop", "from": "c", "to": "d", "unconditional": true},
                 {"op": "configure_workflow", "properties": {"description": "w"}},
                 {"op": "set_parameter", "name": "P"},
                 {"op": "delete_parameter", "name": "P"},
                 {"op": "add_note", "text": "n", "x": 5, "y": 6}]
                """));

    assertEquals(
        List.<WorkflowEdit>of(
            new WorkflowEdit.AddAction("a", "DUMMY", 1, 2, null),
            new WorkflowEdit.DeleteAction("b"),
            new WorkflowEdit.RenameAction("a", "c"),
            new WorkflowEdit.ConfigureAction("c", Map.of("k", "v")),
            new WorkflowEdit.ReplaceAction("c", "<action/>"),
            new WorkflowEdit.SetActionLocation("c", 3, 4),
            new WorkflowEdit.ArrangeActions(List.of()),
            new WorkflowEdit.ArrangeActions(List.of("c")),
            new WorkflowEdit.AddHop("c", "d", true, true, false),
            new WorkflowEdit.AddHop("c", "e", true, false, false),
            new WorkflowEdit.DeleteHop("c", "d"),
            new WorkflowEdit.ChangeHop("c", "d", null, null, true),
            new WorkflowEdit.ConfigureWorkflow(Map.of("description", "w")),
            new WorkflowEdit.SetParameter("P", null, null),
            new WorkflowEdit.DeleteParameter("P"),
            new WorkflowEdit.AddNote("n", 5, 6, null, null)),
        edits);
  }

  @Test
  void aListPropertyIsAnArrayThatTravelsAsJsonText() throws Exception {
    List<PipelineEdit> pipeline =
        McpEdits.pipelineEdits(
            json(
                """
                [{"op": "configure_transform", "name": "a",
                  "properties": {"fields": [{"name": "id", "length": 9}, {"name": "x"}],
                                 "keys": ["a", "b"]}}]
                """));
    List<WorkflowEdit> workflow =
        McpEdits.workflowEdits(
            json(
                """
                [{"op": "add_action", "name": "a", "pluginId": "DUMMY", "x": 1, "y": 2,
                  "actionXml": "<action/>", "properties": {"fields": []}}]
                """));

    assertEquals(
        List.of(
            new PipelineEdit.ConfigureTransform(
                "a",
                Map.of(
                    "fields",
                    "[{\"name\":\"id\",\"length\":9},{\"name\":\"x\"}]",
                    "keys",
                    "[\"a\",\"b\"]"))),
        pipeline);
    assertEquals(
        List.of(
            new WorkflowEdit.AddAction("a", "DUMMY", 1, 2, "<action/>", Map.of("fields", "[]"))),
        workflow);
  }

  private static void assertRefused(String json, String message, boolean pipeline) {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> {
              if (pipeline) {
                McpEdits.pipelineEdits(json(json));
              } else {
                McpEdits.workflowEdits(json(json));
              }
            });
    assertTrue(e.getMessage().contains(message), e.getMessage());
  }

  @Test
  void whatIsWrongIsNamedByEdit() {
    assertRefused("[]", "'edits' is required", true);
    assertRefused("[1]", "Edit 1 is not an object", true);
    assertRefused("[{\"name\": \"a\"}]", "Edit 1: 'op' is required", true);
    assertRefused(
        "[{\"op\": \"delete_transform\", \"name\": \"a\"}, {\"op\": \"add_action\"}]",
        "Edit 2 (add_action): unknown operation",
        true);
    assertRefused("[{\"op\": \"delete_transform\"}]", "Edit 1 (delete_transform): 'name'", true);
    assertRefused(
        "[{\"op\": \"move_transform\", \"name\": \"a\", \"x\": 1.5, \"y\": 1}]",
        "'x' must be a whole number",
        true);
    for (String names : List.of("[]", "\"a\"", "[1]", "[null]")) {
      assertRefused(
          "[{\"op\": \"arrange_transforms\", \"names\": " + names + "}]",
          "'names' must be a list with at least one text",
          true);
    }
    assertRefused(
        "[{\"op\": \"configure_transform\", \"name\": \"a\", \"properties\": {\"file\": {\"name\": \"x\"}}}]",
        "dotted key",
        true);
    assertRefused(
        "[{\"op\": \"configure_transform\", \"name\": \"a\", \"properties\": {}}]",
        "'properties' is empty",
        true);
    assertRefused(
        "[{\"op\": \"configure_transform\", \"name\": \"a\", \"properties\": {\"sql\": \"\"}}]",
        "property 'sql' is empty",
        true);
    assertRefused(
        "[{\"op\": \"change_hop\", \"from\": \"a\", \"to\": \"b\"}]",
        "'enabled' is required",
        true);
    assertRefused(
        "[{\"op\": \"add_hop\", \"from\": \"a\", \"to\": \"b\", \"enabled\": \"yes\"}]",
        "'enabled' must be true or false",
        true);
    assertRefused(
        "[{\"op\": \"change_hop\", \"from\": \"a\", \"to\": \"b\"}]",
        "give at least one of 'enabled', 'evaluation' and 'unconditional'",
        false);
    assertRefused(
        "[{\"op\": \"add_transform\", \"name\": \"a\", \"pluginId\": \"Dummy\", \"x\": 1, \"y\": 1}]",
        "unknown operation",
        false);
    assertRefused("[{\"op\": \"set_error_handling\", \"name\": \"a\"}]", "'to' is required", true);
    assertRefused("[{\"op\": \"set_error_handling\"}]", "unknown operation", false);
    assertRefused("[{\"op\": \"configure_pipeline\"}]", "'properties' is required", true);
    assertRefused("[{\"op\": \"set_parameter\"}]", "'name' is required", false);
    assertRefused(
        "[{\"op\": \"set_parameter\", \"name\": \"P\", \"defaultValue\": 1}]",
        "'defaultValue' must be a text",
        true);
  }

  @Test
  void theSchemaIsJson() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    assertEquals(
        McpEdits.PIPELINE_OPS.size(),
        mapper.readTree(McpEdits.schema(true)).at("/items/properties/op/enum").size());
    assertTrue(
        mapper.readTree(McpEdits.schema(false)).at("/items/properties/actionXml").isObject());
    assertTrue(
        mapper.readTree(McpEdits.schema(true)).at("/items/properties/evaluation").isMissingNode());
  }

  private static Map<String, Object> edit(String op, String from, String to) {
    return Map.of("op", op, "from", from, "to", to);
  }

  @Test
  void theOrderNoteComesWhenTheHopDeletesGoingFirstCanBeWhyAnEditIsBlocked() {
    // A delete_hop after an edit that adds or renames a part, or adds a hop
    for (String op :
        List.of("add_transform", "add_action", "rename_transform", "rename_action", "add_hop")) {
      List<Map<String, Object>> edits = List.of(Map.of("op", op), edit("delete_hop", "A", "B"));
      assertEquals(McpEdits.DELETES_FIRST, McpEdits.orderNote(edits, 1), op);
      assertNull(McpEdits.orderNote(edits, 0), op);
    }
    // A change_hop before a delete_hop of the same hop, named as the editor matches names
    assertEquals(
        McpEdits.DELETES_FIRST,
        McpEdits.orderNote(
            List.of(edit("change_hop", "A", "B"), edit("delete_hop", " a ", "B")), 0));
  }

  @Test
  void noOrderNoteWhenTheOrderGivenIsTheOrderApplied() {
    assertNull(
        McpEdits.orderNote(List.of(edit("delete_hop", "A", "B"), Map.of("op", "add_hop")), 0));
    assertNull(
        McpEdits.orderNote(
            List.of(Map.of("op", "move_transform"), edit("delete_hop", "A", "B")), 1));
    assertNull(
        McpEdits.orderNote(List.of(edit("delete_hop", "A", "B"), edit("change_hop", "A", "B")), 1));
    assertNull(
        McpEdits.orderNote(List.of(edit("change_hop", "A", "B"), edit("delete_hop", "A", "C")), 0));
    assertNull(McpEdits.orderNote(List.of(Map.of("op", "add_hop")), 0));
  }

  @Test
  void theOrderNoteSurvivesEditsThatAreNotObjects() {
    List<Object> edits = new ArrayList<>();
    edits.add("add_hop");
    edits.add(Map.of());
    edits.add(edit("delete_hop", "A", "B"));
    assertNull(McpEdits.orderNote(edits, 0));
    assertNull(McpEdits.orderNote(edits, 1));
    assertNull(McpEdits.orderNote(edits, 2));
  }

  @Test
  void theSchemaSaysTheHopDeletesGoFirst() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    for (boolean pipeline : List.of(true, false)) {
      assertTrue(
          mapper
              .readTree(McpEdits.schema(pipeline))
              .at("/description")
              .asText()
              .contains("every delete_hop is applied first"));
    }
  }
}
