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

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.Selectors;
import org.apache.hop.core.Const;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.installspec.AvailablePlugin;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.projects.ProjectsServiceLocator;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;

/**
 * The tools of the {@code manage} scope, which change the Hop installation instead of a file of the
 * project: they create projects and environments, set their variables, and install plugins.
 *
 * <p>A caller names a project, an environment or a plugin, never a folder, a file or a repository.
 * A new project goes in the standard projects folder and the variables of an environment in the
 * file that Hop GUI proposes; a plugin is one that the marketplace of this installation offers. A
 * variable that looks like a secret gets no value here, so that no secret passes through the model:
 * a person fills it in.
 */
public final class McpManageTools {
  public static final String LIST_PROJECTS = "list_projects";
  public static final String CREATE_PROJECT = "create_project";
  public static final String CREATE_ENVIRONMENT = "create_environment";
  public static final String SET_VARIABLES = "set_variables";
  public static final String LIST_PLUGINS = "list_plugins";
  public static final String INSTALL_PLUGIN = "install_plugin";

  private static final String NAME = "name";
  private static final String PROJECT = "project";
  private static final String ENVIRONMENT = "environment";
  private static final String PURPOSE = "purpose";
  private static final String VARIABLES = "variables";
  private static final String VALUE = "value";
  private static final String DESCRIPTION = "description";
  private static final String REMOVE = "remove";
  private static final String SEARCH = "search";
  private static final String PLUGIN = "plugin";
  private static final String HOME = "home";
  private static final String CONFIG_FILE = "configFile";
  private static final String TO_FILL_IN = "toFillIn";
  private static final String HIDDEN_BY_PROJECT = "hiddenByProject";
  private static final String SERVE = "serve";
  private static final String INSTALLED = "installed";
  private static final String NOTE = "note";

  private static final int MAX_NAME_LENGTH = 100;
  private static final int MAX_VARIABLES = 200;

  /** A name that can't leave the folder it goes in, nor hide in it. */
  private static final Pattern FILE_NAME =
      Pattern.compile("[\\p{L}\\p{N}]([\\p{L}\\p{N} _.()-]*[\\p{L}\\p{N}_)-])?");

  private static final Pattern VARIABLE_NAME = Pattern.compile("[\\p{L}_][\\p{L}\\p{N}_.-]*");

  static final String RESTART_GUI =
      "If Hop GUI is open, restart it before you do anything else in it: it holds the projects and"
          + " environments it started with, and saves those.";

  static final String RESTART_HOP =
      "Hop loads a plugin when it starts: restart this server, and Hop GUI if it is open.";

  private static final String VARIABLES_SCHEMA =
      """
      "variables": {"type": "array", "maxItems": 200,
           "description": "Variables with their value and what they are for. A secret, such as a password, goes without a value: a person fills it in",
           "items": {"type": "object",
             "properties": {
               "name": {"type": "string"},
               "value": {"type": "string"},
               "description": {"type": "string"}},
             "required": ["name"]}}""";

  /** Finds the services of the projects plugin and the marketplace, which may not be there. */
  interface Services {
    IProjectsService projects() throws HopException;

    IPluginInstallService plugins() throws HopException;
  }

  private final Services services;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final String configurationName;
  private final McpRedactor redactor;
  private final ILogChannel log;

  /**
   * @param variables what resolves the folders in the settings of the projects plugin
   * @param metadataProvider the metadata this server uses, with its MCP configuration
   * @param configurationName the name of that configuration, for a new project to be served with,
   *     or null when this server has none
   * @param redactor what tells a secret by its name, and keeps secrets out of the errors
   * @param log where every change is logged
   */
  public McpManageTools(
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String configurationName,
      McpRedactor redactor,
      ILogChannel log) {
    this(
        new Services() {
          @Override
          public IProjectsService projects() throws HopException {
            return ProjectsServiceLocator.find(log, variables);
          }

          @Override
          public IPluginInstallService plugins() throws HopException {
            return PluginInstallServiceLocator.find(log, variables);
          }
        },
        variables,
        metadataProvider,
        configurationName,
        redactor,
        log);
  }

  McpManageTools(
      Services services,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String configurationName,
      McpRedactor redactor,
      ILogChannel log) {
    this.services = services;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.configurationName = StringUtils.trimToNull(configurationName);
    this.redactor = redactor;
    this.log = log;
  }

  /** The tools. They run one at a time, as each reads and writes the same configuration. */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            LIST_PROJECTS,
            "List the projects of this Hop installation, with their home folder, the names of their"
                + " variables and their environments. 'newProjects' is the folder new projects go"
                + " in; without it, "
                + CREATE_PROJECT
                + " can't create any.",
            """
            {"type": "object", "properties": {}}
            """,
            McpTools.READ_ONLY,
            this,
            redactor,
            arguments -> listProjects()));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            CREATE_PROJECT,
            "Create a Hop project: an empty folder of that name in the standard projects folder,"
                + " registered in Hop, with variables that are the same in every environment. Call"
                + " it only once the person agreed. This server stays with the project it was"
                + " started for: to work on the new one, the person adds the command in 'serve' to"
                + " their MCP client.",
            """
            {"type": "object",
             "properties": {
               "name": {"type": "string", "description": "The name of the new project"},
               %s},
             "required": ["name"]}
            """
                .formatted(VARIABLES_SCHEMA),
            McpTools.CHANGES_HOP,
            this,
            redactor,
            this::createProject));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            CREATE_ENVIRONMENT,
            "Create an environment of a project, such as development or production, with the"
                + " variables that differ in it: hosts, users, folders. They go in a file next to"
                + " the project folder, so that they stay out of its version control. Call it only"
                + " once the person agreed. 'toFillIn' names the variables without a value, such as"
                + " secrets, that a person has to fill in in that file: tell them.",
            """
            {"type": "object",
             "properties": {
               "project": {"type": "string", "description": "The project it is for"},
               "name": {"type": "string",
                 "description": "The name of the environment, unique in Hop, such as sales-development"},
               "purpose": {"type": "string",
                 "description": "What it is for, such as Development, Testing, Acceptance or Production"},
               %s},
             "required": ["project", "name"]}
            """
                .formatted(VARIABLES_SCHEMA),
            McpTools.CHANGES_HOP,
            this,
            redactor,
            this::createEnvironment));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            SET_VARIABLES,
            "Set, describe or remove variables of a project, or of an environment. A variable"
                + " without a value keeps the one it has. Those in 'hiddenByProject' have no effect"
                + " in an environment, as its project has them too and wins: set or remove them"
                + " there. Values are never returned. Call it only once the person agreed.",
            """
            {"type": "object",
             "properties": {
               "project": {"type": "string",
                 "description": "The project whose variables to change; or give environment"},
               "environment": {"type": "string",
                 "description": "The environment whose variables to change; or give project"},
               %s,
               "remove": {"type": "array", "items": {"type": "string"},
                 "description": "The names of variables to remove"}}}
            """
                .formatted(VARIABLES_SCHEMA),
            McpTools.CHANGES_HOP,
            this,
            redactor,
            this::setVariables));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            LIST_PLUGINS,
            "List the plugins that can be installed: the optional plugins of Hop, such as Parquet"
                + " or MongoDB, and those of the repositories a person set up in the marketplace."
                + " It asks those repositories over the network.",
            """
            {"type": "object",
             "properties": {
               "search": {"type": "string",
                 "description": "A text to find in the id, name, category or description"}}}
            """,
            McpTools.READS_NETWORK,
            this,
            redactor,
            this::listPlugins));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            INSTALL_PLUGIN,
            "Install a plugin that "
                + LIST_PLUGINS
                + " lists. A plugin is code that runs in Hop, for everyone who uses this"
                + " installation: call it only once the person agreed to this plugin. "
                + RESTART_HOP,
            """
            {"type": "object",
             "properties": {
               "plugin": {"type": "string",
                 "description": "The id of the plugin as list_plugins gives it, such as hop-tech-parquet"}},
             "required": ["plugin"]}
            """,
            McpTools.CHANGES_HOP_FROM_NETWORK,
            this,
            redactor,
            this::installPlugin));
    return tools;
  }

  // ---------------------------------------------------------------------------------------------
  // Projects and environments
  // ---------------------------------------------------------------------------------------------

  Map<String, Object> listProjects() throws HopException {
    IProjectsService projects = projects();
    List<Map<String, Object>> rows = new ArrayList<>();
    for (String project : projects.listProjectNames()) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put(NAME, project);
      row.put(HOME, projects.getProjectHome(project, variables));
      try {
        putText(row, "parent", projects.getParentProject(project, variables));
        List<String> names = names(projects.getProjectVariables(project, variables));
        if (!names.isEmpty()) {
          row.put(VARIABLES, names);
        }
      } catch (HopException e) {
        // Its folder may be gone, or on a drive that isn't there
        row.put("error", redactor.redactXml(StringUtils.strip(e.getMessage())));
      }
      List<Map<String, Object>> environments = new ArrayList<>();
      for (String environment : projects.listEnvironments(project)) {
        Map<String, Object> of = new LinkedHashMap<>();
        of.put(NAME, environment);
        of.put("configFiles", projects.getEnvironmentConfigFiles(environment));
        environments.add(of);
      }
      if (!environments.isEmpty()) {
        row.put("environments", environments);
      }
      rows.add(row);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("projects", rows);
    String folder = projects.suggestProjectHome(NAME, variables);
    if (folder != null) {
      result.put("newProjects", StringUtils.removeEnd(folder, "/" + NAME));
    }
    return result;
  }

  Map<String, Object> createProject(Map<String, Object> arguments) throws HopException {
    String name = newName(arguments, "a project");
    List<Wanted> wanted = variables(arguments);
    IProjectsService projects = projectsToChange();
    if (projects.listProjectNames().stream().anyMatch(name::equalsIgnoreCase)) {
      throw new IllegalArgumentException("There is a project '" + name + "' already");
    }
    String home = projects.suggestProjectHome(name, variables);
    if (StringUtils.isBlank(home)) {
      throw new HopException(
          "There is no folder for new projects: a person sets the standard projects folder in Hop"
              + " GUI, in Configuration, Plugins, Projects, or with"
              + " 'hop conf --standard-projects-folder=<folder>'");
    }
    FileObject folder = HopVfs.getFileObject(home, variables);
    boolean existed = isEmptyFolder(folder);
    try {
      folder.createFolder();
      String configFile = projects.addProject(name, home, variables);
      if (!wanted.isEmpty()) {
        projects.setProjectVariables(name, described(wanted, List.of()), variables);
      }
      // Where Hop GUI saves connections and other metadata objects, so that there is one to use
      FileObject metadata =
          HopVfs.getFileObject(projects.getMetadataFolder(name, variables), variables);
      metadata.createFolder();
      boolean served = takeConfiguration(projects, name, metadata);
      projects.reload();
      requireSaved(projects.listProjectNames().contains(name));
      log.logBasic("Created project '" + name + "' in " + home);
      Map<String, Object> result = new LinkedHashMap<>();
      result.put(PROJECT, name);
      result.put(HOME, home);
      result.put(CONFIG_FILE, filename(configFile));
      putNames(result, wanted, List.of());
      if (served) {
        result.put(SERVE, command(" -j ", name));
      }
      result.put(NOTE, RESTART_GUI);
      return result;
    } catch (Exception e) {
      throw undone(
          "project '" + name + "'",
          e,
          () -> projects.removeProject(name),
          () -> {
            // It was empty or not there, and is remembered so: what is in it now is from this call
            folder.refresh();
            folder.delete(existed ? Selectors.EXCLUDE_SELF : Selectors.SELECT_ALL);
          });
    }
  }

  /**
   * Lets a new project be served as this one is: it gets the MCP configuration of this server and
   * the knowledge store that one names, unless it inherits them.
   *
   * @return whether there is a configuration to serve it with
   */
  private boolean takeConfiguration(
      IProjectsService projects, String project, FileObject metadataFolder) throws HopException {
    McpConfiguration configuration =
        configurationName == null
            ? null
            : metadataProvider.getSerializer(McpConfiguration.class).load(configurationName);
    if (configuration == null) {
      return false;
    }
    List<IHopMetadataProvider> inherited = new ArrayList<>();
    for (String parent : parents(projects, project)) {
      inherited.add(metadata(projects.getMetadataFolder(parent, variables)));
    }
    IHopMetadataProvider own = metadata(HopVfs.getFilename(metadataFolder));
    copy(McpConfiguration.class, configurationName, inherited, own);
    String store = variables.resolve(configuration.getKnowledgeStore());
    if (StringUtils.isNotBlank(store)) {
      copy(McpKnowledgeStoreMeta.class, store, inherited, own);
    }
    return true;
  }

  private IHopMetadataProvider metadata(String folder) {
    return new JsonMetadataProvider(Encr.getEncoder(), folder, variables);
  }

  private <T extends IHopMetadata> void copy(
      Class<T> type, String name, List<IHopMetadataProvider> inherited, IHopMetadataProvider own)
      throws HopException {
    for (IHopMetadataProvider provider : inherited) {
      if (provider.getSerializer(type).exists(name)) {
        return;
      }
    }
    T object = metadataProvider.getSerializer(type).load(name);
    if (object != null) {
      own.getSerializer(type).save(object);
    }
  }

  Map<String, Object> createEnvironment(Map<String, Object> arguments) throws HopException {
    String name = newName(arguments, "an environment");
    List<Wanted> wanted = variables(arguments);
    IProjectsService projects = projectsToChange();
    String project = existingProject(projects, McpTools.text(arguments, PROJECT));
    for (String other : projects.listProjectNames()) {
      if (projects.listEnvironments(other).stream().anyMatch(name::equalsIgnoreCase)) {
        throw new IllegalArgumentException("There is an environment '" + name + "' already");
      }
    }
    String file = projects.suggestEnvironmentConfigFile(project, name, variables);
    if (HopVfs.fileExists(file)) {
      throw new IllegalArgumentException(
          "Its file is there already, and may hold values someone filled in: " + filename(file));
    }
    List<String> hidden = hiddenByProject(projects, project, wanted);
    try {
      save(file, described(wanted, List.of()), List.of());
      projects.addEnvironment(
          name, project, StringUtils.defaultString(text(arguments, PURPOSE)), List.of(file));
      projects.reload();
      requireSaved(projects.listEnvironments(project).contains(name));
      log.logBasic("Created environment '" + name + "' of project '" + project + "'");
      Map<String, Object> result = new LinkedHashMap<>();
      result.put(ENVIRONMENT, name);
      result.put(PROJECT, project);
      result.put(CONFIG_FILE, filename(file));
      putNames(result, wanted, List.of());
      putHidden(result, hidden);
      if (configurationName != null) {
        result.put(SERVE, command(" -e ", name));
      }
      result.put(NOTE, RESTART_GUI);
      return result;
    } catch (Exception e) {
      throw undone(
          "environment '" + name + "'",
          e,
          () -> projects.removeEnvironment(name),
          () -> HopVfs.getFileObject(file).delete());
    }
  }

  Map<String, Object> setVariables(Map<String, Object> arguments) throws HopException {
    List<Wanted> wanted = variables(arguments);
    List<String> remove = namesToRemove(arguments.get(REMOVE));
    if (wanted.isEmpty() && remove.isEmpty()) {
      throw new IllegalArgumentException("Give 'variables' to set, or names to 'remove'");
    }
    boolean ofProject = StringUtils.isNotBlank(text(arguments, PROJECT));
    if (ofProject == StringUtils.isNotBlank(text(arguments, ENVIRONMENT))) {
      throw new IllegalArgumentException("Give either 'project' or 'environment'");
    }
    IProjectsService projects = projects();
    Map<String, Object> result = new LinkedHashMap<>();
    List<DescribedVariable> before;
    List<String> hidden = List.of();
    if (ofProject) {
      String project = existingProject(projects, text(arguments, PROJECT));
      if (projects.isReadOnly(project)) {
        throw new IllegalArgumentException(
            "Project '" + project + "' is read-only: only a person changes its variables");
      }
      before = projects.getProjectVariables(project, variables);
      refuseUnknown(remove, before, Map.of());
      List<String> empty = withoutValue(wanted, before);
      if (!empty.isEmpty()) {
        refuseToHide(empty, inherited(projects, project));
      }
      if (!wanted.isEmpty()) {
        projects.setProjectVariables(project, described(wanted, before), variables);
      }
      if (!remove.isEmpty()) {
        projects.removeProjectVariables(project, remove, variables);
      }
      log.logBasic("Changed the variables of project '" + project + "'");
      result.put(PROJECT, project);
    } else {
      String environment = existingEnvironment(projects, text(arguments, ENVIRONMENT));
      List<String> files = environmentFiles(projects, environment);
      // A later file wins over an earlier one
      String file = files.removeLast();
      before = read(file).getDescribedVariables();
      Map<String, List<DescribedVariable>> inOtherFiles = inFiles(files);
      refuseUnknown(remove, before, inOtherFiles);
      String project = projectOf(projects, environment);
      List<String> empty = withoutValue(wanted, before);
      if (!empty.isEmpty()) {
        refuseToHide(empty, inOtherFiles);
        refuseToHide(empty, inherited(projects, project));
      }
      hidden = hiddenByProject(projects, project, wanted);
      save(file, described(wanted, before), remove);
      log.logBasic("Changed the variables of environment '" + environment + "'");
      result.put(ENVIRONMENT, environment);
      result.put(CONFIG_FILE, filename(file));
    }
    putNames(result, wanted, before);
    putHidden(result, hidden);
    if (!remove.isEmpty()) {
      result.put("removed", remove);
    }
    result.put(NOTE, "This server, and Hop GUI, read them when they start.");
    return result;
  }

  /** Hop saves nothing when it has no hop-config.json to save to, and doesn't say so. */
  private static void requireSaved(boolean saved) throws HopException {
    if (!saved) {
      throw new HopException("Hop didn't save it: is there a hop-config.json that it can write?");
    }
  }

  private String command(String option, String name) {
    return "hop mcp serve -n " + quoted(configurationName) + option + quoted(name);
  }

  private static String quoted(String name) {
    return StringUtils.containsWhitespace(name) ? "\"" + name + "\"" : name;
  }

  // ---------------------------------------------------------------------------------------------
  // Plugins
  // ---------------------------------------------------------------------------------------------

  Map<String, Object> listPlugins(Map<String, Object> arguments) throws HopException {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (AvailablePlugin plugin : available(plugins(), text(arguments, SEARCH))) {
      rows.add(row(plugin));
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("plugins", rows);
    return result;
  }

  Map<String, Object> installPlugin(Map<String, Object> arguments) throws HopException {
    IPluginInstallService plugins = plugins();
    AvailablePlugin plugin = offered(plugins, McpTools.text(arguments, PLUGIN).trim());
    Map<String, Object> result = row(plugin);
    if (plugin.installed()) {
      result.put(NOTE, "It is installed already: nothing was changed");
      return result;
    }
    HopInstallSpec.PluginRef reference = new HopInstallSpec.PluginRef();
    reference.setGroupId(plugin.groupId());
    reference.setArtifactId(plugin.artifactId());
    reference.setVersion(plugin.version());
    HopInstallSpec spec = new HopInstallSpec();
    spec.setPlugins(List.of(reference));
    plugins.install(spec);
    log.logBasic("Installed plugin " + plugin.artifactId() + " " + plugin.version());
    result.put(INSTALLED, true);
    result.put(NOTE, RESTART_HOP);
    return result;
  }

  /**
   * The plugins that the marketplace offers. Two sources can have the same one, such as a mirror:
   * it is there once, from the first, as {@code hop marketplace install} takes it.
   */
  private static List<AvailablePlugin> available(IPluginInstallService plugins, String filter)
      throws HopException {
    Map<String, AvailablePlugin> available = new LinkedHashMap<>();
    for (AvailablePlugin plugin : plugins.findAvailable(filter)) {
      available.putIfAbsent(plugin.groupId() + ":" + plugin.artifactId(), plugin);
    }
    return List.copyOf(available.values());
  }

  /** The plugin of that id, which has to be one the marketplace offers: no other is installed. */
  private static AvailablePlugin offered(IPluginInstallService plugins, String id)
      throws HopException {
    List<AvailablePlugin> found =
        available(plugins, null).stream()
            .filter(
                plugin ->
                    id.equalsIgnoreCase(plugin.artifactId())
                        || id.equalsIgnoreCase(plugin.groupId() + ":" + plugin.artifactId()))
            .toList();
    if (found.isEmpty()) {
      throw new IllegalArgumentException(
          "The marketplace of this Hop has no plugin '"
              + id
              + "': "
              + LIST_PLUGINS
              + " lists them");
    }
    if (found.size() > 1) {
      throw new IllegalArgumentException(
          "There is more than one plugin '"
              + id
              + "': give it as one of "
              + found.stream().map(p -> p.groupId() + ":" + p.artifactId()).toList());
    }
    return found.get(0);
  }

  private static Map<String, Object> row(AvailablePlugin plugin) {
    Map<String, Object> row = new LinkedHashMap<>();
    row.put(PLUGIN, plugin.artifactId());
    putText(row, NAME, plugin.name());
    putText(row, "category", plugin.category());
    putText(row, DESCRIPTION, plugin.description());
    row.put("version", plugin.version());
    row.put("groupId", plugin.groupId());
    row.put("source", plugin.source());
    row.put(INSTALLED, plugin.installed());
    return row;
  }

  private static void putText(Map<String, Object> row, String key, String text) {
    if (StringUtils.isNotBlank(text)) {
      row.put(key, text);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Variables
  // ---------------------------------------------------------------------------------------------

  /**
   * A variable a caller gives.
   *
   * @param value its value; null when it gives none
   * @param description what it is for; null when it doesn't say
   */
  private record Wanted(String name, String value, String description) {}

  private List<Wanted> variables(Map<String, Object> arguments) {
    Object value = arguments.get(VARIABLES);
    if (value == null) {
      return List.of();
    }
    if (!(value instanceof List<?> list) || list.size() > MAX_VARIABLES) {
      throw new IllegalArgumentException(
          "'variables' is a list of at most " + MAX_VARIABLES + " objects with a name");
    }
    List<Wanted> wanted = new ArrayList<>();
    Set<String> names = new LinkedHashSet<>();
    for (Object item : list) {
      if (!(item instanceof Map<?, ?> map) || map.get(NAME) == null) {
        throw new IllegalArgumentException("Each of 'variables' is an object with a name");
      }
      String name = map.get(NAME).toString().trim();
      if (!VARIABLE_NAME.matcher(name).matches() || name.length() > MAX_NAME_LENGTH) {
        throw new IllegalArgumentException("'" + name + "' can't be the name of a variable");
      }
      if (!names.add(name)) {
        throw new IllegalArgumentException("Variable '" + name + "' is given twice");
      }
      refuseSetting(name);
      String text = map.get(VALUE) == null ? null : map.get(VALUE).toString();
      String description = map.get(DESCRIPTION) == null ? null : map.get(DESCRIPTION).toString();
      refuseSecret(name, text, description);
      wanted.add(new Wanted(name, text, description));
    }
    return wanted;
  }

  /**
   * Refuse a variable that sets up Hop itself, such as the one that names the file Hop puts at the
   * top of what it saves: with those, a client would reach files that no tool lets it name.
   */
  private static void refuseSetting(String name) {
    if (StringUtils.startsWithIgnoreCase(name, "HOP_") || "PROJECT_HOME".equalsIgnoreCase(name)) {
      throw new IllegalArgumentException(
          "'" + name + "' is a setting of Hop itself: only a person sets or removes it");
    }
  }

  private void refuseSecret(String name, String value, String description) {
    if (McpRedactor.holdsPlaceholder(value) || McpRedactor.holdsPlaceholder(description)) {
      throw new IllegalArgumentException(
          "'"
              + name
              + "' holds "
              + McpRedactor.REDACTED
              + ", which this server shows in place of a secret. Leave the value out to keep it");
    }
    if (StringUtils.isNotEmpty(value)
        && (redactor.matches(name) || redactor.matches(value))
        && !McpRedactor.isOnlyVariables(value)) {
      throw new IllegalArgumentException(
          "'"
              + name
              + "' looks like a secret, by its name or its value: leave the value out, so that no"
              + " secret passes through this server, and have a person fill it in");
    }
  }

  /** The variables to store: what the caller doesn't say stays as it was. */
  private static List<DescribedVariable> described(
      List<Wanted> wanted, List<DescribedVariable> before) {
    List<DescribedVariable> described = new ArrayList<>();
    for (Wanted variable : wanted) {
      DescribedVariable old = find(before, variable.name());
      described.add(
          new DescribedVariable(
              variable.name(),
              variable.value() == null
                  ? Const.NVL(old == null ? null : old.getValue(), "")
                  : variable.value(),
              variable.description() == null
                  ? Const.NVL(old == null ? null : old.getDescription(), "")
                  : variable.description()));
    }
    return described;
  }

  private static DescribedVariable find(List<DescribedVariable> variables, String name) {
    return variables.stream().filter(v -> name.equals(v.getName())).findFirst().orElse(null);
  }

  private static List<String> names(List<DescribedVariable> variables) {
    return variables.stream().map(DescribedVariable::getName).toList();
  }

  private static List<String> namesToRemove(Object value) {
    if (value == null) {
      return List.of();
    }
    if (!(value instanceof List<?> list)) {
      throw new IllegalArgumentException("'remove' is a list of names");
    }
    return list.stream().map(String::valueOf).map(String::trim).distinct().toList();
  }

  /**
   * @param elsewhere the variables that can't be removed here, by where they are
   */
  private static void refuseUnknown(
      List<String> names,
      List<DescribedVariable> variables,
      Map<String, List<DescribedVariable>> elsewhere) {
    for (String name : names) {
      refuseSetting(name);
      if (find(variables, name) == null) {
        elsewhere.forEach(
            (where, others) -> {
              if (find(others, name) != null) {
                throw new IllegalArgumentException(
                    "'"
                        + name
                        + "' is in "
                        + where
                        + ", which other environments can use too: a person removes it there");
              }
            });
        throw new IllegalArgumentException(
            "There is no variable '" + name + "' to remove. These are there: " + names(variables));
      }
    }
  }

  /**
   * The variables of an environment that its project has too. The values of the project win, so
   * that those of the environment have no effect.
   */
  private List<String> hiddenByProject(
      IProjectsService projects, String project, List<Wanted> wanted) throws HopException {
    List<String> names = names(projects.getProjectVariables(project, variables));
    return wanted.stream().map(Wanted::name).filter(names::contains).toList();
  }

  private static void putHidden(Map<String, Object> result, List<String> hidden) {
    if (!hidden.isEmpty()) {
      result.put(HIDDEN_BY_PROJECT, hidden);
    }
  }

  /** The names of the variables that would get an empty value, as the caller gives none. */
  private static List<String> withoutValue(List<Wanted> wanted, List<DescribedVariable> before) {
    return wanted.stream()
        .filter(variable -> variable.value() == null && find(before, variable.name()) == null)
        .map(Wanted::name)
        .toList();
  }

  /**
   * Refuse an empty value that takes the place of the one a variable has somewhere else.
   *
   * @param names the variables that would get an empty value
   * @param elsewhere the variables whose place it takes, by where they are
   */
  private static void refuseToHide(
      List<String> names, Map<String, List<DescribedVariable>> elsewhere) {
    elsewhere.forEach(
        (where, variables) -> {
          for (String name : names) {
            if (find(variables, name) != null) {
              throw new IllegalArgumentException(
                  "'"
                      + name
                      + "' has its value in "
                      + where
                      + ", and would get an empty one here: give its value too, or have a person"
                      + " change it there");
            }
          }
        });
  }

  /** The variables that a project inherits. */
  private Map<String, List<DescribedVariable>> inherited(IProjectsService projects, String project)
      throws HopException {
    Map<String, List<DescribedVariable>> inherited = new LinkedHashMap<>();
    for (String parent : parents(projects, project)) {
      inherited.put("project '" + parent + "'", projects.getProjectVariables(parent, variables));
    }
    return inherited;
  }

  private static Map<String, List<DescribedVariable>> inFiles(List<String> files)
      throws HopException {
    Map<String, List<DescribedVariable>> inFiles = new LinkedHashMap<>();
    for (String file : files) {
      inFiles.put(filename(file), read(file).getDescribedVariables());
    }
    return inFiles;
  }

  /** The names of the variables that were set, and of those a person has to give a value. */
  private static void putNames(
      Map<String, Object> result, List<Wanted> wanted, List<DescribedVariable> before) {
    if (wanted.isEmpty()) {
      return;
    }
    result.put(VARIABLES, wanted.stream().map(Wanted::name).toList());
    List<String> empty =
        described(wanted, before).stream()
            .filter(variable -> StringUtils.isEmpty(variable.getValue()))
            .map(DescribedVariable::getName)
            .toList();
    if (!empty.isEmpty()) {
      result.put(TO_FILL_IN, empty);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Files and names
  // ---------------------------------------------------------------------------------------------

  private static DescribedVariablesConfigFile read(String filename) throws HopException {
    try {
      DescribedVariablesConfigFile file = new DescribedVariablesConfigFile(filename);
      file.readFromFile();
      return file;
    } catch (Exception e) {
      throw new HopException("Unable to read '" + filename(filename) + "'", e);
    }
  }

  /** Set and remove variables of the file of an environment, or write a new one. */
  private static void save(String filename, List<DescribedVariable> set, List<String> remove)
      throws HopException {
    DescribedVariablesConfigFile file =
        HopVfs.fileExists(filename) ? read(filename) : new DescribedVariablesConfigFile(filename);
    List<DescribedVariable> all = new ArrayList<>(file.getDescribedVariables());
    all.removeIf(variable -> remove.contains(variable.getName()));
    file.setDescribedVariables(all);
    for (DescribedVariable variable : set) {
      file.setDescribedVariable(variable);
    }
    try {
      file.saveToFile();
    } catch (Exception e) {
      throw new HopException("Unable to write '" + filename(filename) + "'", e);
    }
  }

  /** The files that an environment keeps its variables in, those that are there. */
  private static List<String> environmentFiles(IProjectsService projects, String environment)
      throws HopException {
    List<String> files = projects.resolveEnvironmentConfigFiles(environment);
    List<String> found = new ArrayList<>();
    for (String file : files) {
      if (HopVfs.fileExists(file)) {
        found.add(file);
      }
    }
    if (found.isEmpty()) {
      throw new HopException(
          "None of the files of environment '" + environment + "' is there: " + files);
    }
    return found;
  }

  /** The projects that a project inherits from, the nearest first. One that is gone is skipped. */
  private List<String> parents(IProjectsService projects, String project) throws HopException {
    Set<String> parents = new LinkedHashSet<>();
    String parent = projects.getParentProject(project, variables);
    while (projects.listProjectNames().contains(parent)
        && !parent.equals(project)
        && parents.add(parent)) {
      parent = projects.getParentProject(parent, variables);
    }
    return List.copyOf(parents);
  }

  /** A file as people write it, not as a URI. */
  private static String filename(String file) throws HopException {
    return file == null ? null : HopVfs.getFilename(HopVfs.getFileObject(file));
  }

  /**
   * Whether the folder of a new project is there. It has to be empty: a folder with files is a
   * project that a person can add.
   */
  private static boolean isEmptyFolder(FileObject folder) throws HopException {
    try {
      if (!folder.exists()) {
        return false;
      }
      if (!folder.isFolder() || folder.getChildren().length > 0) {
        throw new IllegalArgumentException(
            "'"
                + HopVfs.getFilename(folder)
                + "' has files already: a person can add it as a project in Hop GUI");
      }
      return true;
    } catch (IOException e) {
      throw new HopException("Unable to look into '" + HopVfs.getFilename(folder) + "'", e);
    }
  }

  @FunctionalInterface
  private interface Undo {
    @SuppressWarnings("java:S112") // whatever fails is told with the failure that led to it
    void run() throws Exception;
  }

  /** Puts everything back as it was, so that the call can be made again. */
  private static HopException undone(String what, Exception failure, Undo... undos) {
    HopException exception = new HopException("Unable to create " + what, failure);
    for (Undo undo : undos) {
      try {
        undo.run();
      } catch (Exception e) {
        exception.addSuppressed(e);
      }
    }
    return exception;
  }

  private static String newName(Map<String, Object> arguments, String what) {
    String name = McpTools.text(arguments, NAME).trim();
    if (name.length() > MAX_NAME_LENGTH || !FILE_NAME.matcher(name).matches()) {
      throw new IllegalArgumentException(
          "'"
              + name
              + "' can't be the name of "
              + what
              + " here: use letters, digits, spaces and _ . - ( ), at most "
              + MAX_NAME_LENGTH);
    }
    return name;
  }

  private static String existingProject(IProjectsService projects, String name) {
    return projects.listProjectNames().stream()
        .filter(name.trim()::equals)
        .findFirst()
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "There is no project '" + name + "': " + LIST_PROJECTS + " lists them"));
  }

  private static String existingEnvironment(IProjectsService projects, String name) {
    if (projectOf(projects, name) == null) {
      throw new IllegalArgumentException(
          "There is no environment '" + name + "': " + LIST_PROJECTS + " lists them");
    }
    return name;
  }

  /** The project an environment belongs to, or null when there is no such environment. */
  private static String projectOf(IProjectsService projects, String environment) {
    return projects.listProjectNames().stream()
        .filter(project -> projects.listEnvironments(project).contains(environment))
        .findFirst()
        .orElse(null);
  }

  private static String text(Map<String, Object> arguments, String name) {
    Object value = arguments.get(name);
    return value == null ? null : value.toString().trim();
  }

  /** The projects as they are now: another Hop process may have changed them. */
  private IProjectsService projects() throws HopException {
    IProjectsService projects = services.projects();
    if (projects == null) {
      throw new HopException("The Projects plugin is not installed");
    }
    projects.reload();
    return projects;
  }

  private IProjectsService projectsToChange() throws HopException {
    if (HopConfig.isInMemoryMode()) {
      throw new HopException(
          "This server keeps the configuration of Hop in memory, as it was started with"
              + " --in-memory, --project-locations, --environments or"
              + " --environment-config-files: a new project or environment would be gone when it"
              + " stops. Start it with only -j or -e");
    }
    return projects();
  }

  private IPluginInstallService plugins() throws HopException {
    IPluginInstallService plugins = services.plugins();
    if (plugins == null) {
      throw new HopException("The Marketplace plugin is not installed");
    }
    return plugins;
  }
}
