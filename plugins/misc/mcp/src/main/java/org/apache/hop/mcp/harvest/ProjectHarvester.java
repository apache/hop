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

package org.apache.hop.mcp.harvest;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSelectInfo;
import org.apache.commons.vfs2.FileSelector;
import org.apache.commons.vfs2.NameScope;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.memory.SharedMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker.StringProperty;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;

/**
 * The project layer: the pipelines, workflows and metadata of the enabled project, how they refer
 * to each other, and the names of the variables they use.
 *
 * <p>Nothing that could be a secret is harvested. Of metadata objects only the name and type are
 * kept, of variables only the name and description, never a value, and of SQL only the names of the
 * tables in it.
 */
public class ProjectHarvester {

  /** The name of a variable in an expression like {@code ${NAME}}. */
  static final Pattern VARIABLE_REFERENCE = Pattern.compile("\\$\\{([^${}\\s]+)}");

  /** The file a project's own variables are in, next to its pipelines. */
  static final String PROJECT_CONFIG_FILENAME = "project-config.json";

  /** The path of a pipeline or workflow, relative to the project home. */
  public static final String PROPERTY_PATH = "path";

  /**
   * The SHA-256 of the bytes of a pipeline or workflow when it was harvested, to tell whether the
   * file changed since.
   */
  public static final String PROPERTY_FILE_HASH = "fileHash";

  private static final String PROPERTY_PLUGIN_ID = "pluginId";
  private static final String PROPERTY_LOAD_ERROR = "loadError";

  /** The connection a table is reached with. */
  public static final String PROPERTY_CONNECTION = "connection";

  static final String PROPERTY_DEFINED_IN = "definedIn";
  static final String PROPERTY_INHERITED = "inherited";

  /** Where an object is defined, when that is not a project. */
  static final String DEFINED_IN_SHARED = "shared";

  static final String DEFINED_IN_EXPORT_FILE = "export-file";

  /**
   * A metadata folder outside the registered projects, such as the one of the Hop configuration or
   * one an environment sets with HOP_METADATA_FOLDER.
   */
  static final String DEFINED_IN_METADATA_FOLDER = "metadata-folder";

  static final String DEFINED_IN_OTHER = "other";

  private final ILogChannel log;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final Pattern excludedFiles;

  /** Which metadata type a property type refers to, for example RDBMS_CONNECTION to rdbms. */
  private final Map<HopMetadataPropertyType, String> metadataKeys =
      new EnumMap<>(HopMetadataPropertyType.class);

  private String project;
  private FileObject home;

  /** Variable name to description, collected over the whole project. */
  private final Map<String, String> variableNames = new TreeMap<>();

  /** The tables the transforms and actions of the project use, by node id. */
  private final Map<String, HarvestNode> tables = new TreeMap<>();

  private TableFinder tableFinder;

  /** The source id prefixes of the metadata types that couldn't be listed this time. */
  private final List<String> unlistedSourcePrefixes = new ArrayList<>();

  /** The homes of the other registered projects, to tell where inherited metadata is defined. */
  private Map<String, String> registeredProjectHomes = Map.of();

  /**
   * @param log where to log problems with single files to
   * @param variables the variables of the enabled project
   * @param metadataProvider the metadata of the enabled project
   * @param excludedFiles a regular expression for the paths, relative to the project home, of files
   *     to leave out, or null
   */
  public ProjectHarvester(
      ILogChannel log,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      Pattern excludedFiles) {
    this.log = log;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.excludedFiles = excludedFiles;
  }

  /**
   * What a harvest of a project found.
   *
   * @param sources the sources, all of the project
   * @param unlistedSourcePrefixes the sources of metadata types whose objects couldn't be listed
   *     start with one of these. What the store has for them is still good: keep it.
   */
  public record Harvest(List<HarvestSource> sources, List<String> unlistedSourcePrefixes) {}

  /**
   * Harvest a project.
   *
   * @param projectName the name of the project, used in the ids of everything it contains
   * @param projectHome the folder of the project
   * @param parentProjectName the parent project, or null
   * @param environmentName the environment the project was enabled with, or null
   * @return the sources, all of the project, and the metadata types that couldn't be listed
   * @throws HopException when the project folder can't be read
   */
  public Harvest harvest(
      String projectName, String projectHome, String parentProjectName, String environmentName)
      throws HopException {
    this.project = projectName;
    this.home = HopVfs.getFileObject(projectHome, variables);
    variableNames.clear();
    tables.clear();
    tableFinder = new TableFinder(metadataProvider, variables, this::projectFileText);
    unlistedSourcePrefixes.clear();
    collectMetadataKeys();

    List<HarvestSource> sources = new ArrayList<>();
    sources.add(projectSource(parentProjectName, environmentName));
    for (FileObject file : findFiles()) {
      HarvestSource source = fileSource(file);
      if (source != null) {
        sources.add(source);
      }
    }
    sources.addAll(metadataSources());
    sources.add(variablesSource());
    if (!tables.isEmpty()) {
      sources.add(
          new HarvestSource(
              McpIds.tablesSource(project), project, List.copyOf(tables.values()), List.of()));
    }
    return new Harvest(sources, List.copyOf(unlistedSourcePrefixes));
  }

  private void collectMetadataKeys() {
    metadataKeys.clear();
    for (Class<IHopMetadata> metadataClass : metadataProvider.getMetadataClasses()) {
      HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
      if (annotation != null
          && annotation.hopMetadataPropertyType() != HopMetadataPropertyType.NONE) {
        metadataKeys.put(annotation.hopMetadataPropertyType(), annotation.key());
      }
    }
  }

  private HarvestSource projectSource(String parentProjectName, String environmentName) {
    String projectId = McpIds.projectNode(project);
    Map<String, String> properties = new LinkedHashMap<>();
    if (StringUtils.isNotEmpty(parentProjectName)) {
      properties.put("parentProject", parentProjectName);
    }
    if (StringUtils.isNotEmpty(environmentName)) {
      properties.put("environment", environmentName);
    }
    List<HarvestEdge> edges = new ArrayList<>();
    if (StringUtils.isNotEmpty(parentProjectName)) {
      edges.add(
          new HarvestEdge(
              projectId, McpIds.EDGE_HAS_PARENT, McpIds.projectNode(parentProjectName)));
    }
    for (DescribedVariable variable : readProjectVariables()) {
      String name = variable.getName();
      if (StringUtils.isEmpty(name)) {
        continue;
      }
      variableNames.put(name, StringUtils.trimToNull(variable.getDescription()));
      edges.add(
          new HarvestEdge(
              projectId, McpIds.EDGE_DEFINES_VARIABLE, McpIds.variableNode(project, name)));
    }
    HarvestNode node =
        new HarvestNode(
            projectId,
            project,
            McpIds.LABEL_PROJECT,
            project,
            McpIds.projectSource(project),
            properties,
            null);
    return new HarvestSource(node.sourceId(), project, List.of(node), edges);
  }

  /**
   * The variables of the project's configuration file, names and descriptions only. The file keeps
   * them under {@code config.variables}; their values are not read.
   */
  private List<DescribedVariable> readProjectVariables() {
    List<DescribedVariable> described = new ArrayList<>();
    try {
      FileObject configFile = home.resolveFile(PROJECT_CONFIG_FILENAME, NameScope.CHILD);
      if (!configFile.exists()) {
        return described;
      }
      JsonNode root;
      try (InputStream inputStream = HopVfs.getInputStream(configFile)) {
        root = HopJson.newMapper().readTree(inputStream);
      }
      for (JsonNode variable : root.path("config").path("variables")) {
        String name = variable.path("name").asText(null);
        if (StringUtils.isNotEmpty(name)) {
          described.add(
              new DescribedVariable(name, null, variable.path("description").asText(null)));
        }
      }
    } catch (Exception e) {
      log.logError("Unable to read the variables of project '" + project + "'", e);
    }
    return described;
  }

  private List<FileObject> findFiles() throws HopException {
    try {
      if (!home.exists() || !home.isFolder()) {
        throw new HopException(
            "The home folder of project '" + project + "' doesn't exist: " + home.getName());
      }
      FileObject[] files =
          home.findFiles(
              new FileSelector() {
                @Override
                public boolean includeFile(FileSelectInfo info) {
                  String name = info.getFile().getName().getBaseName();
                  if (!name.endsWith(".hpl") && !name.endsWith(".hwf")) {
                    return false;
                  }
                  String path = relativePath(info.getFile());
                  if (path == null) {
                    log.logError(
                        "Skipping '"
                            + name
                            + "' of project '"
                            + project
                            + "': its path relative to the project home can't be determined");
                    return false;
                  }
                  return !isExcluded(path);
                }

                @Override
                public boolean traverseDescendents(FileSelectInfo info) {
                  // .git, .idea and the like hold nothing of the project's own
                  return info.getDepth() == 0
                      || !info.getFile().getName().getBaseName().startsWith(".");
                }
              });
      List<FileObject> list = new ArrayList<>(files == null ? List.of() : List.of(files));
      list.sort((a, b) -> relativePath(a).compareTo(relativePath(b)));
      return list;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to list the files of project '" + project + "'", e);
    }
  }

  private boolean isExcluded(String relativePath) {
    return McpConfiguration.isExcluded(excludedFiles, relativePath);
  }

  /**
   * The path of a file relative to the project home, or null when it has none. An absolute path
   * would put the folders of this machine (a user name, say) into the store, and ids that differ
   * from one machine to the next.
   */
  private String relativePath(FileObject file) {
    try {
      if (!home.getName().equals(file.getName()) && !home.getName().isDescendent(file.getName())) {
        return null;
      }
      return home.getName().getRelativeName(file.getName());
    } catch (Exception e) {
      return null;
    }
  }

  private HarvestSource fileSource(FileObject file) {
    String path = relativePath(file);
    boolean pipeline = path.endsWith(".hpl");
    String label = pipeline ? McpIds.LABEL_PIPELINE : McpIds.LABEL_WORKFLOW;
    String fileId = McpIds.fileNode(label, project, path);
    String sourceId = McpIds.fileSource(project, path);

    List<HarvestNode> nodes = new ArrayList<>();
    List<HarvestEdge> edges = new ArrayList<>();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put(PROPERTY_PATH, path);
    String name = null;
    String description = null;
    try {
      String filename = HopVfs.getFilename(file);
      byte[] content;
      try (InputStream inputStream = HopVfs.getInputStream(file)) {
        content = inputStream.readAllBytes();
      }
      properties.put(PROPERTY_FILE_HASH, fileHash(content));
      for (String variable : referencedVariables(content)) {
        edges.add(
            new HarvestEdge(
                fileId, McpIds.EDGE_USES_VARIABLE, McpIds.variableNode(project, variable)));
      }
      if (pipeline) {
        PipelineMeta pipelineMeta = new PipelineMeta(filename, metadataProvider, variables);
        name = pipelineMeta.getName();
        description = pipelineMeta.getDescription();
        addTransforms(pipelineMeta, path, fileId, nodes, edges);
      } else {
        WorkflowMeta workflowMeta = new WorkflowMeta(variables, filename, metadataProvider);
        name = workflowMeta.getName();
        description = workflowMeta.getDescription();
        addActions(workflowMeta, path, fileId, nodes, edges);
      }
    } catch (Exception e) {
      // Kept with the error, not left out: left out, the store would drop what it had for it.
      log.logError("Unable to harvest '" + path + "' of project '" + project + "'", e);
      properties.put(PROPERTY_LOAD_ERROR, "true");
    }
    nodes.add(
        0,
        new HarvestNode(
            fileId,
            project,
            label,
            StringUtils.defaultIfEmpty(name, file.getName().getBaseName()),
            sourceId,
            properties,
            StringUtils.trimToNull(description)));
    return new HarvestSource(sourceId, project, nodes, edges);
  }

  /**
   * The hash of a pipeline or workflow as {@link #PROPERTY_FILE_HASH} keeps it.
   *
   * @param file the file
   * @return the SHA-256 of its bytes, in lower-case hexadecimal
   * @throws HopException when the file can't be read
   */
  public static String fileHash(FileObject file) throws HopException {
    try (InputStream inputStream = HopVfs.getInputStream(file)) {
      return fileHash(inputStream.readAllBytes());
    } catch (IOException e) {
      throw new HopException("Unable to read '" + file.getName().getBaseName() + "'", e);
    }
  }

  private static String fileHash(byte[] content) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  private Set<String> referencedVariables(byte[] bytes) {
    String content = new String(bytes, StandardCharsets.UTF_8);
    Set<String> names = new LinkedHashSet<>();
    Matcher matcher = VARIABLE_REFERENCE.matcher(content);
    while (matcher.find()) {
      String variable = matcher.group(1);
      names.add(variable);
      variableNames.putIfAbsent(variable, null);
    }
    return names;
  }

  private void addTransforms(
      PipelineMeta pipelineMeta,
      String path,
      String fileId,
      List<HarvestNode> nodes,
      List<HarvestEdge> edges) {
    for (int i = 0; i < pipelineMeta.nrTransforms(); i++) {
      TransformMeta transformMeta = pipelineMeta.getTransform(i);
      String transformId =
          McpIds.partNode(McpIds.LABEL_TRANSFORM, project, path, transformMeta.getName());
      String pluginId = transformMeta.getPluginId();
      Map<String, String> properties = new LinkedHashMap<>();
      if (pluginId != null) {
        properties.put(PROPERTY_PLUGIN_ID, pluginId);
      }
      nodes.add(
          new HarvestNode(
              transformId,
              project,
              McpIds.LABEL_TRANSFORM,
              transformMeta.getName(),
              McpIds.fileSource(project, path),
              properties,
              StringUtils.trimToNull(transformMeta.getDescription())));
      edges.add(new HarvestEdge(fileId, McpIds.EDGE_CONTAINS, transformId));
      if (pluginId != null) {
        edges.add(
            new HarvestEdge(
                transformId,
                McpIds.EDGE_IS_A,
                McpIds.runtimeNode(McpIds.LABEL_TRANSFORM_TYPE, pluginId)));
      }
      addReferences(transformId, transformMeta.getTransform(), edges);
      addTables(transformId, pluginId, transformMeta.getTransform(), edges);
    }
    for (int i = 0; i < pipelineMeta.nrPipelineHops(); i++) {
      PipelineHopMeta hop = pipelineMeta.getPipelineHop(i);
      if (hop.isEnabled() && hop.getFromTransform() != null && hop.getToTransform() != null) {
        edges.add(
            new HarvestEdge(
                McpIds.partNode(
                    McpIds.LABEL_TRANSFORM, project, path, hop.getFromTransform().getName()),
                McpIds.EDGE_HOP_TO,
                McpIds.partNode(
                    McpIds.LABEL_TRANSFORM, project, path, hop.getToTransform().getName())));
      }
    }
  }

  private void addActions(
      WorkflowMeta workflowMeta,
      String path,
      String fileId,
      List<HarvestNode> nodes,
      List<HarvestEdge> edges) {
    for (ActionMeta actionMeta : workflowMeta.getActions()) {
      String actionId = McpIds.partNode(McpIds.LABEL_ACTION, project, path, actionMeta.getName());
      String pluginId =
          actionMeta.getAction() == null ? null : actionMeta.getAction().getPluginId();
      Map<String, String> properties = new LinkedHashMap<>();
      if (pluginId != null) {
        properties.put(PROPERTY_PLUGIN_ID, pluginId);
      }
      nodes.add(
          new HarvestNode(
              actionId,
              project,
              McpIds.LABEL_ACTION,
              actionMeta.getName(),
              McpIds.fileSource(project, path),
              properties,
              actionMeta.getAction() == null
                  ? null
                  : StringUtils.trimToNull(actionMeta.getDescription())));
      edges.add(new HarvestEdge(fileId, McpIds.EDGE_CONTAINS, actionId));
      if (pluginId != null) {
        edges.add(
            new HarvestEdge(
                actionId,
                McpIds.EDGE_IS_A,
                McpIds.runtimeNode(McpIds.LABEL_ACTION_TYPE, pluginId)));
      }
      addReferences(actionId, actionMeta.getAction(), edges);
      addTables(actionId, pluginId, actionMeta.getAction(), edges);
    }
    for (int i = 0; i < workflowMeta.nrWorkflowHops(); i++) {
      WorkflowHopMeta hop = workflowMeta.getWorkflowHop(i);
      if (hop.isEnabled() && hop.getFromAction() != null && hop.getToAction() != null) {
        edges.add(
            new HarvestEdge(
                McpIds.partNode(McpIds.LABEL_ACTION, project, path, hop.getFromAction().getName()),
                McpIds.EDGE_HOP_TO,
                McpIds.partNode(McpIds.LABEL_ACTION, project, path, hop.getToAction().getName())));
      }
    }
  }

  /**
   * Edges to the metadata objects and the pipeline and workflow files an object names. A name given
   * as a variable expression is left out: its value is not known here, and is not stored.
   */
  private void addReferences(String fromId, Object object, List<HarvestEdge> edges) {
    if (object == null) {
      return;
    }
    Set<String> targets = new LinkedHashSet<>();
    for (Map.Entry<HopMetadataPropertyType, String> entry : metadataKeys.entrySet()) {
      for (StringProperty property :
          HopMetadataPropertyWalker.collectStrings(object, entry.getKey())) {
        String value = property.value();
        if (StringUtils.isNotEmpty(value) && !value.contains("${")) {
          targets.add(McpIds.metadataNode(project, entry.getValue(), value));
        }
      }
    }
    for (HopMetadataPropertyType fileType :
        new HopMetadataPropertyType[] {
          HopMetadataPropertyType.HOP_FILE,
          HopMetadataPropertyType.PIPELINE_FILE,
          HopMetadataPropertyType.WORKFLOW_FILE
        }) {
      for (StringProperty property : HopMetadataPropertyWalker.collectStrings(object, fileType)) {
        String fileId = fileReference(property.value());
        if (fileId != null) {
          targets.add(fileId);
        }
      }
    }
    for (String target : targets) {
      String type =
          target.startsWith(McpIds.LABEL_METADATA + ":")
              ? McpIds.EDGE_USES
              : McpIds.EDGE_REFERENCES;
      edges.add(new HarvestEdge(fromId, type, target));
    }
  }

  /** Edges to the database tables a transform or action uses. */
  private void addTables(String fromId, String pluginId, Object object, List<HarvestEdge> edges) {
    if (object == null) {
      return;
    }
    for (TableFinder.Use use : tableFinder.find(pluginId, object)) {
      String tableId = McpIds.tableNode(project, use.connection(), use.table());
      tables.computeIfAbsent(
          tableId,
          id ->
              new HarvestNode(
                  id,
                  project,
                  McpIds.LABEL_TABLE,
                  use.table(),
                  McpIds.tablesSource(project),
                  Map.of(PROPERTY_CONNECTION, use.connection()),
                  null));
      edges.add(new HarvestEdge(fromId, use.type(), tableId));
    }
  }

  /** The text of a file of the project, or null when it isn't one, is excluded or can't be read. */
  private String projectFileText(String reference) {
    try {
      String resolved = variables.resolve(reference);
      FileObject file = resolved.contains("${") ? null : HopVfs.getFileObject(resolved, variables);
      String path = file == null ? null : relativePath(file);
      if (path == null || isExcluded(path)) {
        return null;
      }
      try (InputStream inputStream = HopVfs.getInputStream(file)) {
        return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
      }
    } catch (Exception e) {
      return null;
    }
  }

  /**
   * The id of the pipeline or workflow a file reference points to, when it lies in the project.
   * Only the path relative to the project home is kept.
   */
  private String fileReference(String value) {
    if (StringUtils.isEmpty(value)) {
      return null;
    }
    String label;
    if (value.endsWith(".hpl")) {
      label = McpIds.LABEL_PIPELINE;
    } else if (value.endsWith(".hwf")) {
      label = McpIds.LABEL_WORKFLOW;
    } else {
      return null;
    }
    try {
      String resolved = variables.resolve(value);
      if (resolved.contains("${")) {
        return null;
      }
      FileObject target = HopVfs.getFileObject(resolved, variables);
      if (!home.getName().isDescendent(target.getName())) {
        return null;
      }
      String path = relativePath(target);
      return path == null ? null : McpIds.fileNode(label, project, path);
    } catch (Exception e) {
      return null;
    }
  }

  private List<HarvestSource> metadataSources() {
    List<HarvestSource> sources = new ArrayList<>();
    for (Class<IHopMetadata> metadataClass : metadataProvider.getMetadataClasses()) {
      HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
      if (annotation == null) {
        continue;
      }
      String key = annotation.key();
      List<String> names;
      IHopMetadataSerializer<IHopMetadata> serializer;
      try {
        serializer = metadataProvider.getSerializer(metadataClass);
        names = new ArrayList<>(serializer.listObjectNames());
      } catch (Exception e) {
        // Keep what the store has for this type: a type that can't be listed isn't a type without
        // objects.
        log.logError(
            "Unable to list the metadata objects of type '"
                + key
                + "', keeping what the store has for them",
            e);
        unlistedSourcePrefixes.add(McpIds.metadataTypeSourcePrefix(project, key));
        continue;
      }
      names.sort(String::compareTo);
      for (String name : names) {
        sources.add(metadataSource(metadataClass, serializer, key, name));
      }
    }
    return sources;
  }

  private HarvestSource metadataSource(
      Class<IHopMetadata> metadataClass,
      IHopMetadataSerializer<IHopMetadata> serializer,
      String key,
      String name) {
    String nodeId = McpIds.metadataNode(project, key, name);
    String sourceId = McpIds.metadataSource(project, key, name);
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("type", key);
    // Objects of a parent project, the shared metadata or the Hop configuration are listed with
    // every project that can use them: say where each one is defined.
    String definedIn = definedIn(metadataClass, name);
    properties.put(PROPERTY_DEFINED_IN, definedIn);
    properties.put(PROPERTY_INHERITED, Boolean.toString(!project.equals(definedIn)));
    List<HarvestEdge> edges = new ArrayList<>();
    edges.add(
        new HarvestEdge(
            nodeId, McpIds.EDGE_IS_A, McpIds.runtimeNode(McpIds.LABEL_METADATA_TYPE, key)));
    try {
      addReferences(nodeId, serializer.load(name), edges);
    } catch (Exception e) {
      log.logError("Unable to load metadata object '" + name + "' of type '" + key + "'", e);
      properties.put(PROPERTY_LOAD_ERROR, "true");
    }
    // A metadata object doesn't point to itself
    edges.removeIf(edge -> edge.toId().equals(nodeId));
    HarvestNode node =
        new HarvestNode(nodeId, project, McpIds.LABEL_METADATA, name, sourceId, properties, null);
    return new HarvestSource(sourceId, project, List.of(node), edges);
  }

  /**
   * Where the object with this name that the project uses is defined: the name of a project (this
   * one or another registered project, such as a parent), {@link #DEFINED_IN_SHARED}, {@link
   * #DEFINED_IN_EXPORT_FILE} or {@link #DEFINED_IN_METADATA_FOLDER}. Never a path.
   */
  String definedIn(Class<IHopMetadata> metadataClass, String name) {
    IHopMetadataProvider provider = holder(metadataProvider, metadataClass, name);
    return provider == null ? project : placeOf(provider);
  }

  /** The provider the object is loaded from: as the multi provider loads, the last one wins. */
  private static IHopMetadataProvider holder(
      IHopMetadataProvider provider, Class<IHopMetadata> metadataClass, String name) {
    if (provider instanceof MultiMetadataProvider multi) {
      List<IHopMetadataProvider> providers = multi.getProviders();
      for (int i = providers.size() - 1; i >= 0; i--) {
        IHopMetadataProvider found = holder(providers.get(i), metadataClass, name);
        if (found != null) {
          return found;
        }
      }
      return null;
    }
    try {
      return provider.getSerializer(metadataClass).exists(name) ? provider : null;
    } catch (Exception e) {
      // This provider can't tell: ask the next one
      return null;
    }
  }

  private String placeOf(IHopMetadataProvider provider) {
    if (provider instanceof SharedMetadataProvider) {
      return DEFINED_IN_SHARED;
    }
    if (provider instanceof SerializableMetadataProvider) {
      return DEFINED_IN_EXPORT_FILE;
    }
    if (!(provider instanceof JsonMetadataProvider json)) {
      return DEFINED_IN_OTHER;
    }
    try {
      FileName folder = HopVfs.getFileObject(variables.resolve(json.getBaseFolder())).getName();
      if (isIn(home.getName(), folder)) {
        return project;
      }
      for (Map.Entry<String, String> other : registeredProjectHomes.entrySet()) {
        if (StringUtils.isEmpty(other.getValue())) {
          continue;
        }
        FileName otherHome = HopVfs.getFileObject(variables.resolve(other.getValue())).getName();
        if (isIn(otherHome, folder)) {
          return other.getKey();
        }
      }
    } catch (Exception e) {
      // A folder that can't be resolved belongs to no project we know of
    }
    return DEFINED_IN_METADATA_FOLDER;
  }

  private static boolean isIn(FileName home, FileName folder) {
    return home.equals(folder) || home.isDescendent(folder);
  }

  /**
   * The other registered projects, name to home folder, to tell which project inherited metadata
   * comes from.
   */
  public ProjectHarvester withRegisteredProjects(Map<String, String> projectHomes) {
    this.registeredProjectHomes =
        projectHomes == null ? Map.of() : new LinkedHashMap<>(projectHomes);
    return this;
  }

  private HarvestSource variablesSource() {
    String sourceId = McpIds.variablesSource(project);
    List<HarvestNode> nodes = new ArrayList<>();
    for (Map.Entry<String, String> variable : variableNames.entrySet()) {
      nodes.add(
          new HarvestNode(
              McpIds.variableNode(project, variable.getKey()),
              project,
              McpIds.LABEL_VARIABLE,
              variable.getKey(),
              sourceId,
              Map.of(),
              variable.getValue()));
    }
    return new HarvestSource(sourceId, project, nodes, List.of());
  }
}
