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

package org.apache.hop.templates.command;

import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.projects.ProjectsServiceLocator;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.templates.catalog.AvailableTemplate;
import org.apache.hop.templates.catalog.CatalogBuilder;
import org.apache.hop.templates.catalog.CatalogListing;
import org.apache.hop.templates.catalog.TemplateCatalogs;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.config.TemplatesConfig;
import org.apache.hop.templates.engine.ConflictPolicy;
import org.apache.hop.templates.engine.ContentReview;
import org.apache.hop.templates.engine.HopVersions;
import org.apache.hop.templates.engine.ITemplateTarget;
import org.apache.hop.templates.engine.PlannedFile;
import org.apache.hop.templates.engine.PlannedVariable;
import org.apache.hop.templates.engine.ProjectFolderTarget;
import org.apache.hop.templates.engine.ReviewItem;
import org.apache.hop.templates.engine.ScratchFolderTarget;
import org.apache.hop.templates.engine.TemplateApplier;
import org.apache.hop.templates.engine.TemplateApplyOptions;
import org.apache.hop.templates.engine.TemplateLocations;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.engine.TemplatePlan;
import org.apache.hop.templates.engine.TemplatePlanner;
import org.apache.hop.templates.engine.TemplateStatus;
import org.apache.hop.templates.engine.TemplateValidator;
import org.apache.hop.templates.metadata.AppliedTemplate;
import org.apache.hop.templates.model.CatalogEntry;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateVariable;
import org.apache.hop.templates.model.VariableScope;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/** {@code hop template}: find templates in catalogs and add them to projects. */
@Getter
@Setter
@Command(
    name = "template",
    mixinStandardHelpOptions = true,
    description = "Find templates in catalogs and add them to projects",
    subcommands = {
      TemplateCommand.CatalogsCommand.class,
      TemplateCommand.ListCommand.class,
      TemplateCommand.ShowCommand.class,
      TemplateCommand.ApplyCommand.class,
      TemplateCommand.StatusCommand.class,
      TemplateCommand.ValidateCommand.class,
      TemplateCommand.PackageCommand.class,
      TemplateCommand.CatalogCommand.class,
      TemplateCommand.TestCommand.class
    })
@HopCommand(id = "template", description = "Find templates in catalogs and add them to projects")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class TemplateCommand implements Runnable, IHopCommand, IHasHopMetadataProvider {

  private CommandLine cmd;
  private IVariables variables;
  private MultiMetadataProvider metadataProvider;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider) {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    wire(cmd, new LogChannel("Templates"), variables);
  }

  private static void wire(CommandLine commandLine, ILogChannel log, IVariables variables) {
    for (CommandLine sub : commandLine.getSubcommands().values()) {
      if (sub.getCommand() instanceof SubCommand command) {
        command.log = log;
        command.variables = variables;
      }
      wire(sub, log, variables);
    }
  }

  @Override
  public void run() {
    cmd.usage(System.out);
  }

  /**
   * The template an author command works on: a template folder, or the descriptor of a sample in
   * {@code samples/.templates}, which describes files in {@code samples}.
   */
  static TemplatePackage authorTemplate(String path) throws HopException {
    try {
      FileObject file = HopVfs.getFileObject(path);
      if (file.isFile()
          && file.getName().getBaseName().endsWith(TemplateCatalogs.SAMPLES_DESCRIPTOR_SUFFIX)) {
        // Its files are those of the folder above .templates: anywhere else that could be any
        // folder, up to the root of the file system
        if (!TemplateCatalogs.SAMPLES_TEMPLATES_FOLDER.equals(
            file.getParent().getName().getBaseName())) {
          throw new HopException(
              path
                  + " is not in a "
                  + TemplateCatalogs.SAMPLES_TEMPLATES_FOLDER
                  + " folder: give the folder of a template, or the descriptor of a sample in"
                  + " samples/"
                  + TemplateCatalogs.SAMPLES_TEMPLATES_FOLDER);
        }
        return TemplatePackage.fromDescriptor(file, file.getParent().getParent());
      }
      return TemplatePackage.fromFolder(file);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read the template " + path, e);
    }
  }

  /** The shared part of every subcommand: failures print one line and return exit code 1. */
  abstract static class SubCommand implements Callable<Integer> {
    protected ILogChannel log;
    protected IVariables variables;

    @Override
    public Integer call() {
      try {
        return execute();
      } catch (HopException e) {
        System.err.println("ERROR: " + StringUtils.strip(e.getMessage()));
        return 1;
      }
    }

    abstract int execute() throws HopException;

    TemplateCatalogs catalogs() {
      return new TemplateCatalogs(log, variables);
    }

    List<CatalogListing> listings() throws HopException {
      return catalogs().load(TemplatesConfig.load());
    }

    static void printJson(Object value) throws HopException {
      try {
        System.out.println(
            HopJson.newMapper()
                .enable(SerializationFeature.INDENT_OUTPUT)
                .writeValueAsString(value));
      } catch (Exception e) {
        throw new HopException("Unable to write JSON", e);
      }
    }

    static void printListingErrors(List<CatalogListing> listings) {
      for (CatalogListing listing : listings) {
        if (listing.getError() != null) {
          System.err.println(
              "WARNING: catalog " + listing.getSource().getId() + ": " + listing.getError());
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Catalogs

  @Command(
      name = "catalogs",
      mixinStandardHelpOptions = true,
      description = "List, add and remove the catalogs Hop reads templates from",
      subcommands = {
        CatalogsCommand.CatalogsListCommand.class,
        CatalogsCommand.CatalogsAddCommand.class,
        CatalogsCommand.CatalogsRemoveCommand.class
      })
  public static class CatalogsCommand extends SubCommand {
    @Override
    int execute() throws HopException {
      return new CatalogsListCommand().list(log, variables);
    }

    @Command(name = "list", mixinStandardHelpOptions = true, description = "List the catalogs")
    public static class CatalogsListCommand extends SubCommand {
      @Override
      int execute() throws HopException {
        return list(log, variables);
      }

      int list(ILogChannel log, IVariables variables) throws HopException {
        TemplateCatalogs catalogs = new TemplateCatalogs(log, variables);
        System.out.println(
            TemplateCatalogs.SAMPLES_ID + "  (ships with Hop)  " + catalogs.samplesFolder());
        for (TemplateCatalogSource source : TemplatesConfig.load().getCatalogs()) {
          System.out.println(
              source.getId()
                  + "  "
                  + (source.isEnabled() ? "" : "(disabled)  ")
                  + source.getUrl()
                  + (source.credentials().hasCredentialsConfigured() ? "  (credentials set)" : ""));
        }
        return 0;
      }
    }

    @Command(
        name = "add",
        mixinStandardHelpOptions = true,
        description =
            "Add a catalog. Prefer HOP_TEMPLATES_<ID>_USERNAME / _PASSWORD or _TOKEN over storing"
                + " a password; a password stored here is obfuscated, not encrypted.")
    public static class CatalogsAddCommand extends SubCommand {
      @Parameters(index = "0", paramLabel = "ID", description = "Catalog id")
      private String id;

      @Parameters(
          index = "1",
          paramLabel = "URL",
          description = "The catalog file: https, a local file or folder")
      private String url;

      @Option(names = "--name", description = "A name to show")
      private String name;

      @Option(names = "--username", description = "Username, may be a variable")
      private String username;

      @Option(names = "--password", description = "Password or token, may be a variable")
      private String password;

      @Option(names = "--auth-type", description = "auto (default), none, basic or token")
      private String authType;

      @Option(names = "--keys-url", description = "Where the publisher's public keys are")
      private String keysUrl;

      @Override
      int execute() throws HopException {
        if (!TemplateValidator.isValidId(id) || TemplateCatalogs.SAMPLES_ID.equals(id)) {
          throw new HopException("Choose another catalog id than '" + id + "'");
        }
        TemplateLocations.checkAllowed(url);
        TemplatesConfig config = TemplatesConfig.load();
        if (config.findCatalog(id) != null) {
          throw new HopException("Catalog '" + id + "' exists already");
        }
        TemplateCatalogSource source = new TemplateCatalogSource(id, url);
        source.setName(StringUtils.defaultIfBlank(name, id));
        source.setUsername(username);
        source.setPassword(password);
        if (StringUtils.isNotBlank(authType)) {
          source.setAuthType(authType);
        }
        source.setKeysUrl(keysUrl);
        CatalogListing listing = catalogs().load(source);
        if (listing.getError() != null) {
          System.err.println("WARNING: the catalog cannot be read now: " + listing.getError());
        }
        config.getCatalogs().add(source);
        config.save();
        System.out.println("Added catalog " + id);
        return 0;
      }
    }

    @Command(name = "remove", mixinStandardHelpOptions = true, description = "Remove a catalog")
    public static class CatalogsRemoveCommand extends SubCommand {
      @Parameters(index = "0", paramLabel = "ID", description = "Catalog id")
      private String id;

      @Override
      int execute() throws HopException {
        TemplatesConfig config = TemplatesConfig.load();
        TemplateCatalogSource source = config.findCatalog(id);
        if (source == null) {
          throw new HopException("No catalog '" + id + "'");
        }
        config.getCatalogs().remove(source);
        config.save();
        System.out.println("Removed catalog " + id);
        return 0;
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Finding templates

  @Command(
      name = "list",
      mixinStandardHelpOptions = true,
      description = "List the templates in the catalogs: the newest version that fits this Hop")
  public static class ListCommand extends SubCommand {
    @Option(names = "--catalog", description = "Only this catalog")
    private String catalogId;

    @Option(
        names = "--all-versions",
        description = "Every version, also those for other Hop versions")
    private boolean allVersions;

    @Option(names = "--json", description = "Print JSON")
    private boolean json;

    @Override
    int execute() throws HopException {
      List<CatalogListing> listings = listings();
      printListingErrors(listings);
      List<AvailableTemplate> templates =
          allVersions
              ? TemplateCatalogs.all(listings)
              : TemplateCatalogs.newest(listings, HopVersions.current());
      List<Map<String, Object>> rows = new ArrayList<>();
      for (AvailableTemplate template : templates) {
        if (StringUtils.isNotBlank(catalogId)
            && !template.getCatalogId().equalsIgnoreCase(catalogId)) {
          continue;
        }
        CatalogEntry entry = template.getEntry();
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("catalog", template.getCatalogId());
        row.put("id", entry.getId());
        row.put("version", entry.getVersion());
        row.put("type", entry.getType() == null ? null : entry.getType().yamlValue());
        row.put("access", entry.getAccess() == null ? null : entry.getAccess().yamlValue());
        row.put("title", entry.getTitle());
        rows.add(row);
      }
      if (json) {
        printJson(rows);
      } else {
        for (Map<String, Object> row : rows) {
          System.out.println(
              row.get("catalog")
                  + "  "
                  + row.get("id")
                  + "  "
                  + row.get("version")
                  + "  "
                  + row.get("type")
                  + ("entitled".equals(row.get("access")) ? "  (entitled)" : "")
                  + "  "
                  + StringUtils.defaultString((String) row.get("title")));
        }
      }
      return 0;
    }
  }

  /**
   * Options to pick a template: from a catalog by id, or from a local folder. {@code --version} is
   * the template version here, so the commands that use this add {@code -h/--help} themselves
   * instead of picocli's standard help options, which also claim {@code --version}.
   */
  abstract static class TemplateChoice extends SubCommand {
    @Option(
        names = {"-h", "--help"},
        usageHelp = true,
        description = "Show this help message and exit.")
    protected boolean helpRequested;

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "ID",
        description = "Template id in the catalogs")
    protected String id;

    @Option(names = "--catalog", description = "The catalog, when several list the template")
    protected String catalogId;

    @Option(names = "--version", description = "A version; default the newest that fits this Hop")
    protected String version;

    @Option(names = "--from", description = "A template folder instead of a catalog")
    protected String from;

    protected AvailableTemplate chosen;

    TemplatePackage choose(Path workFolder) throws HopException {
      if (StringUtils.isNotBlank(from)) {
        return TemplatePackage.fromFolder(HopVfs.getFileObject(variables.resolve(from)));
      }
      if (StringUtils.isBlank(id)) {
        throw new HopException("Give a template id, or a template folder with --from");
      }
      List<CatalogListing> listings = listings();
      printListingErrors(listings);
      chosen = TemplateCatalogs.find(listings, id, catalogId, version, HopVersions.current());
      return catalogs().fetch(chosen, workFolder);
    }

    @SuppressWarnings("java:S5443") // an owner-only temporary folder, used by this process only
    static Path workFolder() throws HopException {
      try {
        return Files.createTempDirectory("hop-template");
      } catch (Exception e) {
        throw new HopException("Unable to create a temporary folder", e);
      }
    }

    static void deleteQuietly(Path folder) {
      try (var walk = Files.walk(folder)) {
        walk.sorted(Comparator.reverseOrder())
            .forEach(
                p -> {
                  try {
                    Files.deleteIfExists(p);
                  } catch (Exception e) {
                    // left for the system to clean up
                  }
                });
      } catch (Exception e) {
        // a temporary folder; the system cleans it up eventually
      }
    }
  }

  @Command(
      name = "show",
      description = "Show a template: what it is, what it needs, its variables and what to review")
  public static class ShowCommand extends TemplateChoice {
    @Option(names = "--json", description = "Print JSON")
    private boolean json;

    @Override
    int execute() throws HopException {
      Path work = workFolder();
      try {
        TemplatePackage templatePackage = choose(work);
        TemplateDescriptor descriptor = templatePackage.getDescriptor();
        if (json) {
          Map<String, Object> out = new LinkedHashMap<>();
          out.put("descriptor", descriptor);
          out.put("files", templatePackage.getFiles());
          out.put(
              "review",
              ContentReview.review(templatePackage).stream()
                  .map(r -> r.getFile() + ": " + r.getWhat())
                  .toList());
          printJson(out);
          return 0;
        }
        PrintStream out = System.out;
        out.println(
            descriptor.getTitle()
                + " ("
                + descriptor.getId()
                + " "
                + descriptor.getVersion()
                + ")");
        out.println(
            "Type: " + (descriptor.getType() == null ? "?" : descriptor.getType().yamlValue()));
        out.println("Licence: " + StringUtils.defaultString(descriptor.getLicence()));
        if (chosen != null) {
          out.println("Catalog: " + chosen.getCatalogId());
          if (StringUtils.isNotBlank(chosen.getEntry().getPurchaseUrl())) {
            out.println("Access: " + chosen.getEntry().getPurchaseUrl());
          }
        }
        if (descriptor.getEula() != null) {
          out.println(
              "Licence agreement: "
                  + StringUtils.defaultString(descriptor.getEula().getUrl())
                  + " (version "
                  + StringUtils.defaultIfBlank(descriptor.getEula().getVersion(), "1")
                  + ")");
        }
        if (StringUtils.isNotBlank(descriptor.getDescription())) {
          out.println();
          out.println(descriptor.getDescription());
        }
        out.println();
        out.println("Files: " + templatePackage.getFiles().size());
        if (descriptor.getVariables() != null && !descriptor.getVariables().isEmpty()) {
          out.println("Variables:");
          for (TemplateVariable variable : descriptor.getVariables()) {
            out.println(
                "  "
                    + variable.getName()
                    + "  ("
                    + variable.effectiveScope().yamlValue()
                    + (variable.isSecret() ? ", secret" : "")
                    + ")"
                    + (variable.getDefaultValue() == null
                        ? ""
                        : "  default " + variable.getDefaultValue())
                    + (variable.getExample() == null ? "" : "  e.g. " + variable.getExample()));
          }
        }
        if (descriptor.getRequires() != null && !descriptor.getRequires().isEmpty()) {
          out.println("Requires:");
          descriptor
              .getRequires()
              .getPlugins()
              .forEach(
                  p ->
                      out.println(
                          "  plugin "
                              + p.getArtifactId()
                              + (p.getVersion() == null ? "" : " " + p.getVersion())));
          descriptor
              .getRequires()
              .getDependencies()
              .forEach(
                  d ->
                      out.println(
                          "  jar "
                              + d.getGroupId()
                              + ":"
                              + d.getArtifactId()
                              + ":"
                              + d.getVersion()));
        }
        List<ReviewItem> review = ContentReview.review(templatePackage);
        if (!review.isEmpty()) {
          out.println("Review before running:");
          review.forEach(r -> out.println("  " + r.getFile() + ": " + r.getWhat()));
        }
        return 0;
      } finally {
        deleteQuietly(work);
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Adding templates

  @Command(
      name = "apply",
      description =
          "Add a template to a project (--project) or create a new project from it (--new-project)."
              + " Nothing runs when a template is added.")
  public static class ApplyCommand extends TemplateChoice {
    @Option(names = "--project", description = "The registered project to add the template to")
    private String project;

    @Option(names = "--new-project", description = "Create a project with this name")
    private String newProject;

    @Option(names = "--home", description = "The folder of the new project")
    private String home;

    @Option(
        names = "--environment",
        description =
            "The environment for environment variables. For a new project, the name of its"
                + " environment (default <name>-dev); 'none' for no environment")
    private String environment;

    @Option(names = "--folder", description = "Items template: the folder in the project")
    private String folder;

    @Option(
        names = "--set",
        paramLabel = "NAME=VALUE",
        description = "A variable value; repeat for more")
    private Map<String, String> values = new LinkedHashMap<>();

    @Option(
        names = "--conflicts",
        description = "When a file exists with other content: skip (default), overwrite or rename")
    private String conflicts = "skip";

    @Option(names = "--overwrite-variables", description = "Replace values the project has already")
    private boolean overwriteVariables;

    @Option(
        names = "--accept-eula",
        paramLabel = "VERSION",
        description = "Accept the licence agreement")
    private String acceptEula;

    @Option(
        names = "--install-plugins",
        description = "Install missing plugins through the marketplace")
    private boolean installPlugins;

    @Option(names = "--dry-run", description = "Only show what would happen")
    private boolean dryRun;

    @Option(names = "--json", description = "Print JSON")
    private boolean json;

    @Override
    int execute() throws HopException {
      if (StringUtils.isBlank(project) == StringUtils.isBlank(newProject)) {
        throw new HopException("Give either --project or --new-project");
      }
      IProjectsService projects = ProjectsServiceLocator.find(log, variables);
      if (projects == null) {
        throw new HopException("Templates need the projects plugin");
      }
      Path work = workFolder();
      try {
        TemplatePackage templatePackage = choose(work);
        ProjectFolderTarget target;
        if (StringUtils.isNotBlank(newProject)) {
          if (StringUtils.isBlank(home)) {
            throw new HopException("Give the folder of the new project with --home");
          }
          String environmentName =
              "none".equalsIgnoreCase(environment)
                  ? null
                  : StringUtils.defaultIfBlank(environment, newProject + "-dev");
          target =
              ProjectFolderTarget.forNewProject(
                  log, projects, newProject, variables.resolve(home), environmentName, variables);
        } else {
          target = ProjectFolderTarget.forProject(log, projects, project, variables);
        }
        TemplateApplyOptions options = new TemplateApplyOptions();
        options.setFolder(folder);
        options.setConflicts(ConflictPolicy.fromValue(conflicts));
        options.setValues(values);
        options.setEnvironment(StringUtils.isNotBlank(newProject) ? null : environment);
        options.setOverwriteVariables(overwriteVariables);
        options.setEulaVersion(acceptEula);
        if (chosen != null) {
          options.setCatalogId(chosen.getCatalogId());
          options.setCatalogUrl(chosen.getListing().getConfiguredUrl());
        }
        IPluginInstallService installService = PluginInstallServiceLocator.find(log, variables);
        if (installPlugins && installService == null) {
          throw new HopException("--install-plugins needs the marketplace plugin");
        }
        TemplatePlan plan =
            new TemplatePlanner(HopVersions.current(), installService)
                .plan(templatePackage, target, options);
        if (dryRun || !plan.isApplicable()) {
          report(plan, null);
          return plan.isApplicable() ? 0 : 1;
        }
        if (installPlugins
            && plan.getMissingPlugins() != null
            && !plan.getMissingPlugins().isEmpty()) {
          installService.install(templatePackage.getDescriptor().getRequires().toInstallSpec());
        }
        AppliedTemplate record = new TemplateApplier().apply(plan, target);
        report(plan, record);
        return 0;
      } finally {
        deleteQuietly(work);
      }
    }

    private void report(TemplatePlan plan, AppliedTemplate record) throws HopException {
      if (json) {
        printJson(TemplateReport.of(plan, record));
        return;
      }
      PrintStream out = System.out;
      TemplateDescriptor descriptor = plan.getTemplatePackage().getDescriptor();
      out.println(
          (record == null ? "Plan for " : "Added ")
              + descriptor.getId()
              + " "
              + descriptor.getVersion()
              + (plan.getFolder() == null || plan.getFolder().isEmpty()
                  ? ""
                  : " in " + plan.getFolder()));
      for (PlannedFile file : plan.getFiles()) {
        out.println("  " + file.getAction() + "  " + file.getTarget());
      }
      for (PlannedVariable variable : plan.getVariables()) {
        out.println(
            "  variable "
                + variable.getName()
                + " ("
                + variable.getScope().yamlValue()
                + (variable.getScope() == VariableScope.ENVIRONMENT && plan.getEnvironment() != null
                    ? " " + plan.getEnvironment()
                    : "")
                + "): "
                + variable.getAction());
      }
      plan.getRequirementChanges().forEach(c -> out.println("  hop-env.yaml: " + c));
      if (plan.getMissingPlugins() != null) {
        plan.getMissingPlugins()
            .forEach(
                m ->
                    out.println(
                        "  not installed: " + m + (installPlugins ? "" : " (--install-plugins)")));
      }
      plan.getReview().forEach(r -> out.println("  review: " + r.getFile() + ": " + r.getWhat()));
      plan.getWarnings().forEach(w -> out.println("WARNING: " + w));
      plan.getErrors().forEach(e -> System.err.println("ERROR: " + e));
    }
  }

  @Command(
      name = "status",
      mixinStandardHelpOptions = true,
      description = "List the templates added to a project and the added files changed since")
  public static class StatusCommand extends SubCommand {
    @Option(names = "--project", required = true, description = "The project")
    private String project;

    @Option(names = "--json", description = "Print JSON")
    private boolean json;

    @Override
    int execute() throws HopException {
      IProjectsService projects = ProjectsServiceLocator.find(log, variables);
      if (projects == null) {
        throw new HopException("Templates need the projects plugin");
      }
      ProjectFolderTarget target =
          ProjectFolderTarget.forProject(log, projects, project, variables);
      List<TemplateStatus> statuses = TemplateStatus.of(target);
      if (json) {
        printJson(statuses);
        return 0;
      }
      if (statuses.isEmpty()) {
        System.out.println("No templates were added to project " + project);
      }
      for (TemplateStatus status : statuses) {
        System.out.println(
            status.getId()
                + "  "
                + status.getVersion()
                + "  "
                + StringUtils.defaultString(status.getCatalogId())
                + "  added "
                + status.getAppliedOn());
        status.getChangedFiles().forEach(f -> System.out.println("  changed: " + f));
        status.getMissingFiles().forEach(f -> System.out.println("  removed: " + f));
      }
      return 0;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // For template authors

  @Command(
      name = "validate",
      mixinStandardHelpOptions = true,
      description = "Check a template folder before publishing it")
  public static class ValidateCommand extends SubCommand {
    @Parameters(
        index = "0",
        paramLabel = "FOLDER",
        description =
            "The template folder, or the .template.yaml of a sample in a samples/.templates"
                + " folder")
    private String folder;

    @Override
    int execute() throws HopException {
      TemplatePackage templatePackage = authorTemplate(variables.resolve(folder));
      TemplateValidator.Result result = TemplateValidator.validate(templatePackage);
      result.getWarnings().forEach(w -> System.out.println("WARNING: " + w));
      result.getErrors().forEach(e -> System.err.println("ERROR: " + e));
      if (result.isValid()) {
        System.out.println("OK: " + templatePackage.getDescriptor().getId());
        return 0;
      }
      return 1;
    }
  }

  @Command(
      name = "package",
      mixinStandardHelpOptions = true,
      description = "Validate a template folder and zip it, printing the sha256 for a catalog")
  public static class PackageCommand extends SubCommand {
    @Parameters(
        index = "0",
        paramLabel = "FOLDER",
        description =
            "The template folder, or the .template.yaml of a sample in a samples/.templates"
                + " folder")
    private String folder;

    @Option(
        names = {"-o", "--output"},
        description = "The archive; default <id>-<version>.zip")
    private String output;

    @Override
    int execute() throws HopException {
      TemplatePackage templatePackage = authorTemplate(variables.resolve(folder));
      TemplateValidator.Result result = TemplateValidator.validate(templatePackage);
      result.getWarnings().forEach(w -> System.out.println("WARNING: " + w));
      if (!result.isValid()) {
        result.getErrors().forEach(e -> System.err.println("ERROR: " + e));
        return 1;
      }
      Path zip =
          Path.of(
              StringUtils.defaultIfBlank(
                  output, CatalogBuilder.archiveName(templatePackage.getDescriptor())));
      CatalogBuilder.pack(templatePackage, zip);
      try {
        System.out.println(zip + "  sha256 " + TemplateCatalogs.sha256(zip));
      } catch (Exception e) {
        throw new HopException("Unable to read " + zip, e);
      }
      return 0;
    }
  }

  @Command(
      name = "catalog",
      mixinStandardHelpOptions = true,
      description =
          "Validate and package every template folder in FOLDER, and write catalog.yaml with the"
              + " archives in the output folder. Older versions listed there are kept.")
  public static class CatalogCommand extends SubCommand {
    @Parameters(index = "0", paramLabel = "FOLDER", description = "A folder of template folders")
    private String folder;

    @Option(
        names = {"-o", "--output"},
        required = true,
        description = "The output folder")
    private String output;

    @Option(names = "--title", description = "The title of the catalog")
    private String title;

    @Override
    int execute() throws HopException {
      List<String> problems =
          CatalogBuilder.build(
              Path.of(variables.resolve(folder)), Path.of(variables.resolve(output)), title);
      problems.forEach(p -> (p.startsWith("ERROR") ? System.err : System.out).println(p));
      if (problems.stream().anyMatch(p -> p.startsWith("ERROR"))) {
        return 1;
      }
      System.out.println("Wrote " + Path.of(variables.resolve(output)).resolve("catalog.yaml"));
      return 0;
    }
  }

  @Command(
      name = "test",
      mixinStandardHelpOptions = true,
      description =
          "Validate a template folder and add it to an empty scratch folder, as a check for CI")
  public static class TestCommand extends SubCommand {
    @Parameters(
        index = "0",
        paramLabel = "FOLDER",
        description =
            "The template folder, or the .template.yaml of a sample in a samples/.templates"
                + " folder")
    private String folder;

    @Option(names = "--set", paramLabel = "NAME=VALUE", description = "A variable value")
    private Map<String, String> values = new LinkedHashMap<>();

    @Override
    int execute() throws HopException {
      TemplatePackage templatePackage = authorTemplate(variables.resolve(folder));
      TemplateValidator.Result result = TemplateValidator.validate(templatePackage);
      result.getWarnings().forEach(w -> System.out.println("WARNING: " + w));
      result.getErrors().forEach(e -> System.err.println("ERROR: " + e));
      if (!result.isValid()) {
        return 1;
      }
      Path scratch = TemplateChoice.workFolder();
      try {
        ITemplateTarget target =
            new ScratchFolderTarget(HopVfs.getFileObject(scratch.toString()), List.of("test"));
        TemplateApplyOptions options = new TemplateApplyOptions();
        options.setValues(values);
        if (templatePackage.getDescriptor().getEula() != null) {
          options.setEulaVersion(
              StringUtils.defaultIfBlank(
                  templatePackage.getDescriptor().getEula().getVersion(), "1"));
        }
        TemplatePlan plan =
            new TemplatePlanner(HopVersions.current(), null).plan(templatePackage, target, options);
        plan.getWarnings().forEach(w -> System.out.println("WARNING: " + w));
        if (!plan.isApplicable()) {
          plan.getErrors().forEach(e -> System.err.println("ERROR: " + e));
          return 1;
        }
        new TemplateApplier().apply(plan, target);
        System.out.println(
            "OK: "
                + templatePackage.getDescriptor().getId()
                + " adds "
                + plan.getFiles().size()
                + " files");
        return 0;
      } finally {
        TemplateChoice.deleteQuietly(scratch);
      }
    }
  }
}
