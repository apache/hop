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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.workflow.edit.WorkflowEdit;

/**
 * The edit operations of the propose tools, as JSON objects with an {@code op}, and the {@link
 * PipelineEdit}s and {@link WorkflowEdit}s they stand for.
 */
final class McpEdits {
  static final String OP = "op";

  static final String ADD_TRANSFORM = "add_transform";
  static final String DELETE_TRANSFORM = "delete_transform";
  static final String RENAME_TRANSFORM = "rename_transform";
  static final String CONFIGURE_TRANSFORM = "configure_transform";
  static final String REPLACE_TRANSFORM = "replace_transform";
  static final String MOVE_TRANSFORM = "move_transform";
  static final String ARRANGE_TRANSFORMS = "arrange_transforms";
  static final String ADD_ACTION = "add_action";
  static final String DELETE_ACTION = "delete_action";
  static final String RENAME_ACTION = "rename_action";
  static final String CONFIGURE_ACTION = "configure_action";
  static final String REPLACE_ACTION = "replace_action";
  static final String MOVE_ACTION = "move_action";
  static final String ARRANGE_ACTIONS = "arrange_actions";
  static final String ADD_HOP = "add_hop";
  static final String DELETE_HOP = "delete_hop";
  static final String CHANGE_HOP = "change_hop";
  static final String SET_ERROR_HANDLING = "set_error_handling";
  static final String CONFIGURE_PIPELINE = "configure_pipeline";
  static final String CONFIGURE_WORKFLOW = "configure_workflow";
  static final String SET_PARAMETER = "set_parameter";
  static final String DELETE_PARAMETER = "delete_parameter";
  static final String ADD_NOTE = "add_note";

  static final List<String> PIPELINE_OPS =
      List.of(
          ADD_TRANSFORM,
          DELETE_TRANSFORM,
          RENAME_TRANSFORM,
          CONFIGURE_TRANSFORM,
          REPLACE_TRANSFORM,
          MOVE_TRANSFORM,
          ARRANGE_TRANSFORMS,
          ADD_HOP,
          DELETE_HOP,
          CHANGE_HOP,
          SET_ERROR_HANDLING,
          CONFIGURE_PIPELINE,
          SET_PARAMETER,
          DELETE_PARAMETER,
          ADD_NOTE);

  static final List<String> WORKFLOW_OPS =
      List.of(
          ADD_ACTION,
          DELETE_ACTION,
          RENAME_ACTION,
          CONFIGURE_ACTION,
          REPLACE_ACTION,
          MOVE_ACTION,
          ARRANGE_ACTIONS,
          ADD_HOP,
          DELETE_HOP,
          CHANGE_HOP,
          CONFIGURE_WORKFLOW,
          SET_PARAMETER,
          DELETE_PARAMETER,
          ADD_NOTE);

  private static final String NAME = "name";
  private static final String NAMES = "names";
  private static final String NEW_NAME = "newName";
  private static final String PLUGIN_ID = "pluginId";
  private static final String PROPERTIES = "properties";

  /** The edits a delete_hop after them may have expected to be applied first. */
  private static final List<String> ORDER_SENSITIVE_OPS =
      List.of(ADD_TRANSFORM, ADD_ACTION, RENAME_TRANSFORM, RENAME_ACTION, ADD_HOP);

  private static final String PIPELINE_PROPERTIES =
      "Every transform also takes description, copies (how many run side by side), distribute"
          + " (false copies every row to every hop) and partitioning.method and"
          + " partitioning.schema_name: get_component_schema without pluginId tells more."
          + " configure_pipeline: description, extended_description or pipeline_version."
          + " set_error_handling, optional: max_errors, max_pct_errors and min_pct_rows, and the"
          + " fields it adds, nr_valuename, codes_valuename, descriptions_valuename and"
          + " fields_valuename";

  private static final String WORKFLOW_PROPERTIES =
      "Every action also takes parallel: true runs the actions after it side by side."
          + " configure_workflow: description, extended_description or workflow_version";

  static final String DELETES_FIRST =
      "delete_hop edits are applied before the other edits of a batch";

  private static final String FROM = "from";
  private static final String TO = "to";
  private static final String ENABLED = "enabled";
  private static final String EVALUATION = "evaluation";
  private static final String UNCONDITIONAL = "unconditional";
  private static final String TEXT = "text";
  private static final String DEFAULT_VALUE = "defaultValue";
  private static final String DESCRIPTION = "description";

  private static final ObjectMapper JSON = new ObjectMapper();

  private McpEdits() {}

  /** The edits of a pipeline, from the {@code edits} argument. */
  static List<PipelineEdit> pipelineEdits(Object value) {
    List<PipelineEdit> edits = new ArrayList<>();
    List<Map<String, Object>> objects = objects(value);
    for (int i = 0; i < objects.size(); i++) {
      Edit edit = new Edit(i, objects.get(i), PIPELINE_OPS);
      edits.add(
          switch (edit.op) {
            case ADD_TRANSFORM ->
                new PipelineEdit.AddTransform(
                    edit.text(NAME),
                    edit.text(PLUGIN_ID),
                    edit.integer("x"),
                    edit.integer("y"),
                    edit.optionalText("transformXml"),
                    edit.properties(false));
            case DELETE_TRANSFORM -> new PipelineEdit.DeleteTransform(edit.text(NAME));
            case RENAME_TRANSFORM ->
                new PipelineEdit.RenameTransform(edit.text(NAME), edit.text(NEW_NAME));
            case CONFIGURE_TRANSFORM ->
                new PipelineEdit.ConfigureTransform(edit.text(NAME), edit.properties(true));
            case REPLACE_TRANSFORM ->
                new PipelineEdit.ReplaceTransform(edit.text(NAME), edit.text("transformXml"));
            case MOVE_TRANSFORM ->
                new PipelineEdit.SetTransformLocation(
                    edit.text(NAME), edit.integer("x"), edit.integer("y"));
            case ARRANGE_TRANSFORMS -> new PipelineEdit.ArrangeTransforms(edit.texts(NAMES));
            case ADD_HOP ->
                new PipelineEdit.AddHop(edit.text(FROM), edit.text(TO), edit.bool(ENABLED, true));
            case DELETE_HOP -> new PipelineEdit.DeleteHop(edit.text(FROM), edit.text(TO));
            case CHANGE_HOP ->
                new PipelineEdit.ChangeHop(
                    edit.text(FROM), edit.text(TO), edit.requiredChange(ENABLED));
            case SET_ERROR_HANDLING ->
                new PipelineEdit.SetErrorHandling(
                    edit.text(NAME), edit.text(TO), edit.properties(false));
            case CONFIGURE_PIPELINE -> new PipelineEdit.ConfigurePipeline(edit.properties(true));
            case SET_PARAMETER ->
                new PipelineEdit.SetParameter(
                    edit.text(NAME),
                    edit.optionalText(DEFAULT_VALUE),
                    edit.optionalText(DESCRIPTION));
            case DELETE_PARAMETER -> new PipelineEdit.DeleteParameter(edit.text(NAME));
            default -> edit.addNote(PipelineEdit.AddNote::new);
          });
    }
    return edits;
  }

  /** The edits of a workflow, from the {@code edits} argument. */
  static List<WorkflowEdit> workflowEdits(Object value) {
    List<WorkflowEdit> edits = new ArrayList<>();
    List<Map<String, Object>> objects = objects(value);
    for (int i = 0; i < objects.size(); i++) {
      Edit edit = new Edit(i, objects.get(i), WORKFLOW_OPS);
      edits.add(
          switch (edit.op) {
            case ADD_ACTION ->
                new WorkflowEdit.AddAction(
                    edit.text(NAME),
                    edit.text(PLUGIN_ID),
                    edit.integer("x"),
                    edit.integer("y"),
                    edit.optionalText("actionXml"),
                    edit.properties(false));
            case DELETE_ACTION -> new WorkflowEdit.DeleteAction(edit.text(NAME));
            case RENAME_ACTION ->
                new WorkflowEdit.RenameAction(edit.text(NAME), edit.text(NEW_NAME));
            case CONFIGURE_ACTION ->
                new WorkflowEdit.ConfigureAction(edit.text(NAME), edit.properties(true));
            case REPLACE_ACTION ->
                new WorkflowEdit.ReplaceAction(edit.text(NAME), edit.text("actionXml"));
            case MOVE_ACTION ->
                new WorkflowEdit.SetActionLocation(
                    edit.text(NAME), edit.integer("x"), edit.integer("y"));
            case ARRANGE_ACTIONS -> new WorkflowEdit.ArrangeActions(edit.texts(NAMES));
            case ADD_HOP ->
                new WorkflowEdit.AddHop(
                    edit.text(FROM),
                    edit.text(TO),
                    edit.bool(ENABLED, true),
                    edit.bool(EVALUATION, true),
                    edit.bool(UNCONDITIONAL, false));
            case DELETE_HOP -> new WorkflowEdit.DeleteHop(edit.text(FROM), edit.text(TO));
            case CHANGE_HOP -> {
              Boolean enabled = edit.optionalBool(ENABLED);
              Boolean evaluation = edit.optionalBool(EVALUATION);
              Boolean unconditional = edit.optionalBool(UNCONDITIONAL);
              if (enabled == null && evaluation == null && unconditional == null) {
                throw edit.error(
                    "give at least one of 'enabled', 'evaluation' and 'unconditional'");
              }
              yield new WorkflowEdit.ChangeHop(
                  edit.text(FROM), edit.text(TO), enabled, evaluation, unconditional);
            }
            case CONFIGURE_WORKFLOW -> new WorkflowEdit.ConfigureWorkflow(edit.properties(true));
            case SET_PARAMETER ->
                new WorkflowEdit.SetParameter(
                    edit.text(NAME),
                    edit.optionalText(DEFAULT_VALUE),
                    edit.optionalText(DESCRIPTION));
            case DELETE_PARAMETER -> new WorkflowEdit.DeleteParameter(edit.text(NAME));
            default -> edit.addNote(WorkflowEdit.AddNote::new);
          });
    }
    return edits;
  }

  /** How an edit is named in a message: its position, counted from 1, and its operation. */
  static String describe(int index, Object op) {
    return "Edit " + (index + 1) + (op == null ? "" : " (" + op + ")");
  }

  /**
   * Why a blocked edit may be blocked when the caller expected the edits in the order given: the
   * editor checks and applies every delete_hop before the other edits. Null when that can't be the
   * reason.
   *
   * <p>A delete_hop after an edit that adds or renames a {@code part} or adds a hop may have
   * expected that edit to come first. A change_hop before a delete_hop of the same hop finds that
   * hop deleted already.
   *
   * @param objects the edits as the caller gave them
   * @param index the position of the blocked edit
   */
  static String orderNote(List<?> objects, int index) {
    String op = op(objects, index);
    if (DELETE_HOP.equals(op)) {
      for (int i = 0; i < index; i++) {
        String earlier = op(objects, i);
        if (earlier != null && ORDER_SENSITIVE_OPS.contains(earlier)) {
          return DELETES_FIRST;
        }
      }
    } else if (CHANGE_HOP.equals(op)) {
      for (int i = index + 1; i < objects.size(); i++) {
        if (DELETE_HOP.equals(op(objects, i)) && sameHop(objects, index, i)) {
          return DELETES_FIRST;
        }
      }
    }
    return null;
  }

  private static String op(List<?> objects, int index) {
    return objects.get(index) instanceof Map<?, ?> map && map.get(OP) instanceof String op
        ? op
        : null;
  }

  private static boolean sameHop(List<?> objects, int first, int second) {
    Map<?, ?> a = (Map<?, ?>) objects.get(first);
    Map<?, ?> b = (Map<?, ?>) objects.get(second);
    return sameName(a.get(FROM), b.get(FROM)) && sameName(a.get(TO), b.get(TO));
  }

  /** Names as the editor matches them: trimmed, ignoring case. */
  private static boolean sameName(Object a, Object b) {
    return a instanceof String x && b instanceof String y && x.trim().equalsIgnoreCase(y.trim());
  }

  /** The JSON schema of the {@code edits} argument. */
  static String schema(boolean pipeline) {
    String part = pipeline ? "transform" : "action";
    List<String> ops = pipeline ? PIPELINE_OPS : WORKFLOW_OPS;
    StringBuilder enumeration = new StringBuilder("[");
    for (String op : ops) {
      enumeration.append(enumeration.length() > 1 ? "," : "").append('"').append(op).append('"');
    }
    enumeration.append(']');
    String hopFields =
        pipeline
            ? ""
            : """
              "evaluation": {"type": "boolean",
                "description": "add_hop, change_hop: follow the hop when the action succeeds (true, the default for add_hop) or fails (false)"},
              "unconditional": {"type": "boolean",
                "description": "add_hop, change_hop: follow the hop whatever the result (false by default for add_hop)"},
              """;
    String xmlField =
        pipeline
            ? """
              "transformXml": {"type": "string",
                "description": "replace_transform, optional for add_transform: a <transform> element of the same plugin to take the settings from"},
              """
            : """
              "actionXml": {"type": "string",
                "description": "replace_action, optional for add_action: an <action> element of the same plugin to take the settings from"},
              """;
    return """
        {"type": "array", "minItems": 1,
         "description": "The edits, applied in the order given, except delete_hop: every delete_hop is applied first",
         "items": {"type": "object",
          "properties": {
           "op": {"type": "string", "enum": %s},
           "name": {"type": "string",
             "description": "The %s the edit is about; for add_%s the name of the new one, for set_parameter and delete_parameter that of the parameter"},
           "newName": {"type": "string", "description": "rename_%s: the new name"},
           "pluginId": {"type": "string",
             "description": "add_%s: the plugin id, such as %s"},
           "x": {"type": "integer", "description": "add_%s, move_%s, add_note: position on the canvas"},
           "y": {"type": "integer", "description": "add_%s, move_%s, add_note: position on the canvas"},
           "names": {"type": "array", "minItems": 1, "items": {"type": "string"},
             "description": "arrange_%ss, optional: the %ss to arrange along their hops, as a block whose top-left corner is where theirs is now, so add new ones at a free place; without it, all of them, and any x and y will do for those the edits before it add"},
           "properties": {"type": "object", "additionalProperties": {"type": ["string", "number", "boolean", "array"]},
             "description": "add_%s, configure_%s: properties by their key, dotted for a nested one (file.name). A list property takes an array that replaces the whole list: an item is an object with the keys of its properties, or a value, written as in the XML of the file (get_component_schema lists them). %s"},
           %s"from": {"type": "string", "description": "add_hop, delete_hop, change_hop: the %s the hop starts at"},
           "to": {"type": "string", "description": "add_hop, delete_hop, change_hop: the %s the hop goes to%s"},
           "enabled": {"type": "boolean", "description": "add_hop (true by default), change_hop"},
           %s"text": {"type": "string", "description": "add_note: the text of the note"},
           "defaultValue": {"type": "string", "description": "set_parameter: the default value, used when the one who starts it gives none; without it, it stays as it is"},
           "description": {"type": "string", "description": "set_parameter: what the parameter is for; without it, it stays as it is"},
           "width": {"type": "integer", "description": "add_note: optional width"},
           "height": {"type": "integer", "description": "add_note: optional height"}},
          "required": ["op"]}}
        """
        .formatted(
            enumeration,
            part,
            part,
            part,
            part,
            pipeline ? "Dummy or TableInput" : "SPECIAL (Start) or DUMMY",
            part,
            part,
            part,
            part,
            part,
            part,
            part,
            part,
            pipeline ? PIPELINE_PROPERTIES : WORKFLOW_PROPERTIES,
            xmlField,
            part,
            part,
            pipeline
                ? "; set_error_handling: the transform that gets the rows 'name' fails on, over a hop"
                    + " that is added when it isn't there"
                : "",
            hopFields);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> objects(Object value) {
    if (!(value instanceof List<?> list) || list.isEmpty()) {
      throw new IllegalArgumentException("'edits' is required: a list of edit operations");
    }
    List<Map<String, Object>> objects = new ArrayList<>();
    for (int i = 0; i < list.size(); i++) {
      if (!(list.get(i) instanceof Map<?, ?> map)) {
        throw new IllegalArgumentException(describe(i, null) + " is not an object");
      }
      objects.add((Map<String, Object>) map);
    }
    return objects;
  }

  @FunctionalInterface
  private interface NoteFactory<T> {
    T create(String text, int x, int y, Integer width, Integer height);
  }

  /** One edit object, with what it says read field by field. */
  private static final class Edit {
    private final int index;
    private final Map<String, Object> fields;
    private final String op;

    Edit(int index, Map<String, Object> fields, List<String> ops) {
      this.index = index;
      this.fields = fields;
      Object value = fields.get(OP);
      if (value == null) {
        throw new IllegalArgumentException(describe(index, null) + ": 'op' is required");
      }
      if (!ops.contains(value.toString())) {
        throw new IllegalArgumentException(
            describe(index, value) + ": unknown operation, use one of " + String.join(", ", ops));
      }
      this.op = value.toString();
    }

    IllegalArgumentException error(String message) {
      return new IllegalArgumentException(describe(index, op) + ": " + message);
    }

    String text(String name) {
      String text = optionalText(name);
      if (StringUtils.isBlank(text)) {
        throw error("'" + name + "' is required");
      }
      return text;
    }

    String optionalText(String name) {
      Object value = fields.get(name);
      if (value == null) {
        return null;
      }
      if (!(value instanceof String text)) {
        throw error("'" + name + "' must be a text");
      }
      return text;
    }

    /** The texts of a list, or none when it is left out. */
    List<String> texts(String name) {
      Object value = fields.get(name);
      if (value == null) {
        return List.of();
      }
      if (!(value instanceof List<?> list)
          || list.isEmpty()
          || !list.stream().allMatch(String.class::isInstance)) {
        throw error("'" + name + "' must be a list with at least one text");
      }
      return list.stream().map(String.class::cast).toList();
    }

    int integer(String name) {
      Integer value = optionalInteger(name);
      if (value == null) {
        throw error("'" + name + "' is required");
      }
      return value;
    }

    Integer optionalInteger(String name) {
      Object value = fields.get(name);
      if (value == null) {
        return null;
      }
      if (!(value instanceof Number number) || number.doubleValue() != number.intValue()) {
        throw error("'" + name + "' must be a whole number");
      }
      return number.intValue();
    }

    boolean bool(String name, boolean defaultValue) {
      Boolean value = optionalBool(name);
      return value == null ? defaultValue : value;
    }

    Boolean optionalBool(String name) {
      Object value = fields.get(name);
      if (value == null) {
        return null;
      }
      if (!(value instanceof Boolean b)) {
        throw error("'" + name + "' must be true or false");
      }
      return b;
    }

    Boolean requiredChange(String name) {
      Boolean value = optionalBool(name);
      if (value == null) {
        throw error("'" + name + "' is required");
      }
      return value;
    }

    /**
     * The properties as texts. Numbers and true or false are accepted as JSON gives them, and an
     * array, for a list property, as JSON text. An object is not: a nested property is named with a
     * dotted key.
     */
    Map<String, String> properties(boolean required) {
      Object value = fields.get(PROPERTIES);
      if (value == null) {
        if (required) {
          throw error("'" + PROPERTIES + "' is required");
        }
        return null;
      }
      if (!(value instanceof Map<?, ?> map)) {
        throw error("'" + PROPERTIES + "' must be an object");
      }
      Map<String, String> properties = new LinkedHashMap<>();
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        Object property = entry.getValue();
        if (property instanceof Map<?, ?>) {
          throw error(
              "property '"
                  + entry.getKey()
                  + "' must be a text, a number, true or false, or an array for a list; name a"
                  + " nested property with a dotted key");
        }
        String text;
        if (property instanceof List<?> list) {
          try {
            text = JSON.writeValueAsString(list);
          } catch (JsonProcessingException e) {
            throw error("property '" + entry.getKey() + "' can't be read as an array");
          }
        } else {
          text = property == null ? null : property.toString();
        }
        if (StringUtils.isEmpty(text)) {
          // The editor skips it, and nothing would say so
          throw error(
              "property '"
                  + entry.getKey()
                  + "' is empty, and an edit can't empty one: leave it out to keep what it has");
        }
        properties.put(String.valueOf(entry.getKey()), text);
      }
      if (required && properties.isEmpty()) {
        throw error("'" + PROPERTIES + "' is empty");
      }
      return properties;
    }

    <T> T addNote(NoteFactory<T> factory) {
      return factory.create(
          text(TEXT),
          integer("x"),
          integer("y"),
          optionalInteger("width"),
          optionalInteger("height"));
    }
  }
}
