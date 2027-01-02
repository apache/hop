/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.mcp.serve;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;

/**
 * The tools of the {@code propose} scope that read the files of the active project: get_transform
 * and get_action give the XML of one transform or action, as Hop writes it and as replace_transform
 * and replace_action take it, get_metadata_object gives the JSON of one metadata object, as
 * propose_metadata_change takes it, and compare_files tells how two pipelines or workflows differ.
 * They read a file as it is now, not as the harvest found it, and change nothing. What they return
 * goes through the {@link McpRedactor} first.
 *
 * <p>They are propose tools, not read tools, because they serve settings, such as SQL or a URL: the
 * read tools serve what a harvest stores, which holds no values, and only proposals show settings.
 */
public final class McpFileTools {
  public static final String GET_TRANSFORM = "get_transform";
  public static final String GET_ACTION = "get_action";
  public static final String GET_METADATA_OBJECT = "get_metadata_object";
  public static final String COMPARE_FILES = "compare_files";

  private static final String PATH = "path";
  private static final String OTHER_PATH = "otherPath";
  private static final String NAME = "name";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final McpRedactor redactor;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that can't be read; null for none
   * @param variables the variables of the active project
   * @param metadataProvider the metadata of the active project
   * @param redactor what keeps secrets out
   */
  public McpFileTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.redactor = redactor;
  }

  /** The tools. */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    return List.of(
        McpTools.projectSpecification(
            jsonMapper,
            COMPARE_FILES,
            "Compare two pipelines, or two workflows, of the active Hop project as they are now:"
                + " the transforms or actions and the hops that only one of them has, those that"
                + " only have another name, and a diff from 'path' to 'otherPath' of each one that"
                + " differs and of the other settings, such as the parameters. Where something is"
                + " on the canvas doesn't count, nor who saved the files and when. A secret shows"
                + " as [redacted], or as [redacted, changed] when it differs. Give 'name' to"
                + " compare one transform or action only.",
            """
            {"type": "object",
             "properties": {
               "path": {"type": "string",
                 "description": "The one file, relative to the project home, such as load/orders.hpl"},
               "otherPath": {"type": "string",
                 "description": "The other file, of the same type"},
               "name": {"type": "string",
                 "description": "The name of a transform or action that both have; leave it out to compare all of the files"}},
             "required": ["path", "otherPath"]}
            """,
            McpTools.READ_ONLY,
            null,
            redactor,
            this::compareFiles),
        McpTools.projectSpecification(
            jsonMapper,
            GET_TRANSFORM,
            description("transform", "pipeline", ".hpl", "replace_transform"),
            schema("load/orders" + McpProposeTools.PIPELINE_EXTENSION, "transform"),
            McpTools.READ_ONLY,
            null,
            redactor,
            this::getTransform),
        McpTools.projectSpecification(
            jsonMapper,
            GET_ACTION,
            description("action", "workflow", ".hwf", "replace_action"),
            schema("main" + McpProposeTools.WORKFLOW_EXTENSION, "action"),
            McpTools.READ_ONLY,
            null,
            redactor,
            this::getAction),
        McpTools.projectSpecification(
            jsonMapper,
            GET_METADATA_OBJECT,
            "Get the settings of one metadata object of the active Hop project, such as a database"
                + " connection (type rdbms), as the JSON Hop saves it as and "
                + McpMetadataChanges.PROPOSE_METADATA_CHANGE
                + " changes. It reads the file as it is now, not as the harvest found it, and"
                + " changes nothing. A secret shows as [redacted], one that only refers to"
                + " variables as it is, and an empty one as an empty text. An unknown name gives"
                + " an error with the names there are. Objects the project inherits, such as from"
                + " a parent project, are not shown.",
            """
            {"type": "object",
             "properties": {
               "type": {"type": "string",
                 "description": "The key of the metadata type, such as rdbms"},
               "name": {"type": "string", "description": "The name of the object"}},
             "required": ["type", "name"]}
            """,
            McpTools.READ_ONLY,
            null,
            redactor,
            this::getMetadataObject));
  }

  private static String description(String part, String type, String extension, String replace) {
    return ("Get the XML of one %s of a %s (%s) of the active Hop project, as Hop writes it and as"
            + " %s takes it: its type, settings and position. It reads the file as it is now,"
            + " not as the harvest found it, and changes nothing. A secret shows as [redacted]:"
            + " to change a %s that has one, use configure_%s with the properties to change,"
            + " which keeps the secret.")
        .formatted(part, type, extension, replace, part, part);
  }

  private static String schema(String example, String part) {
    return """
        {"type": "object",
         "properties": {
           "path": {"type": "string",
             "description": "The file, relative to the project home, such as %s"},
           "name": {"type": "string", "description": "The name of the %s"}},
         "required": ["path", "name"]}
        """
        .formatted(example, part);
  }

  Map<String, Object> getTransform(Map<String, Object> arguments) throws HopException {
    McpProposeTools.ProjectFile file = file(arguments, PATH, McpProposeTools.PIPELINE_EXTENSION);
    String name = McpTools.text(arguments, NAME);
    PipelineMeta pipelineMeta = pipeline(file);
    TransformMeta transform = pipelineMeta.findTransform(name.trim());
    if (transform == null) {
      throw new IllegalArgumentException(
          "There is no transform '"
              + name
              + "' in '"
              + file.path()
              + "'; its transforms are: "
              + String.join(", ", pipelineMeta.getTransformNames()));
    }
    return result(file, transform.getName(), transform.getPluginId(), transform.getXml());
  }

  Map<String, Object> getAction(Map<String, Object> arguments) throws HopException {
    McpProposeTools.ProjectFile file = file(arguments, PATH, McpProposeTools.WORKFLOW_EXTENSION);
    String name = McpTools.text(arguments, NAME);
    WorkflowMeta workflowMeta = workflow(file);
    ActionMeta action = workflowMeta.findAction(name.trim());
    if (action == null) {
      throw new IllegalArgumentException(
          "There is no action '"
              + name
              + "' in '"
              + file.path()
              + "'; its actions are: "
              + String.join(
                  ", ", workflowMeta.getActions().stream().map(ActionMeta::getName).toList()));
    }
    return result(file, action.getName(), action.getAction().getPluginId(), action.getXml());
  }

  Map<String, Object> getMetadataObject(Map<String, Object> arguments) throws HopException {
    return McpMetadataChanges.getMetadataObject(
        arguments,
        new McpAgentToolContext(
            GET_METADATA_OBJECT,
            null,
            projectHome,
            excludedFiles,
            variables,
            redactor,
            metadataProvider,
            null),
        redactor);
  }

  Map<String, Object> compareFiles(Map<String, Object> arguments) throws HopException {
    boolean pipelines =
        Strings.CI.endsWith(
            McpTools.text(arguments, PATH).trim(), McpProposeTools.PIPELINE_EXTENSION);
    String extension =
        pipelines ? McpProposeTools.PIPELINE_EXTENSION : McpProposeTools.WORKFLOW_EXTENSION;
    McpProposeTools.ProjectFile file = file(arguments, PATH, extension);
    McpProposeTools.ProjectFile other = file(arguments, OTHER_PATH, extension);
    String xml = pipelines ? pipeline(file).getXml(variables) : workflow(file).getXml(variables);
    String otherXml =
        pipelines ? pipeline(other).getXml(variables) : workflow(other).getXml(variables);
    McpFileComparison comparison = new McpFileComparison(redactor);
    Object name = arguments.get(NAME);
    Map<String, Object> differences =
        name == null || StringUtils.isBlank(name.toString())
            ? comparison.compare(xml, otherXml)
            : comparison.compare(xml, otherXml, name.toString().trim());

    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PATH, file.path());
    result.put(OTHER_PATH, other.path());
    result.put("same", differences.isEmpty());
    result.putAll(differences);
    return result;
  }

  private PipelineMeta pipeline(McpProposeTools.ProjectFile file) throws HopException {
    try {
      return new PipelineMeta(HopVfs.getFilename(file.file()), metadataProvider, variables);
    } catch (Exception e) {
      throw new HopException("Unable to read pipeline '" + file.path() + "'", e);
    }
  }

  private WorkflowMeta workflow(McpProposeTools.ProjectFile file) throws HopException {
    try {
      return new WorkflowMeta(variables, HopVfs.getFilename(file.file()), metadataProvider);
    } catch (Exception e) {
      throw new HopException("Unable to read workflow '" + file.path() + "'", e);
    }
  }

  /** A pipeline or workflow of the project that exists and may be read, by an argument. */
  private McpProposeTools.ProjectFile file(
      Map<String, Object> arguments, String argument, String extension) throws HopException {
    McpProposeTools.ProjectFile file =
        McpProposeTools.projectFile(
            projectHome, excludedFiles, variables, McpTools.text(arguments, argument), extension);
    try {
      if (!file.file().isFile()) {
        throw new IllegalArgumentException("'" + file.path() + "' doesn't exist");
      }
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
    return file;
  }

  private Map<String, Object> result(
      McpProposeTools.ProjectFile file, String name, String pluginId, String xml) {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PATH, file.path());
    result.put(NAME, name);
    result.put("pluginId", pluginId);
    result.put("xml", redactor.redactXml(StringUtils.strip(xml)));
    return result;
  }
}
