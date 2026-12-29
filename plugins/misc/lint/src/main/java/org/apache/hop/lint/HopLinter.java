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
package org.apache.hop.lint;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.lint.registry.EffectiveRuleSet;
import org.apache.hop.lint.registry.LintConfigurationException;
import org.apache.hop.lint.registry.RuleRegistry;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

/**
 * Main engine class that orchestrates the entire linting process. This class loads configuration,
 * registers rules, and executes linting on Hop projects.
 */
public class HopLinter {

  private static final ILogChannel log = LogChannel.GENERAL;

  /** A file that could not be read or linted. */
  public static final String SYSTEM_FILE_PROCESSING = "SYSTEM-001";

  /** A lint run that could not be completed. */
  public static final String SYSTEM_CONFIGURATION = "SYSTEM-002";

  /** A metadata file that could not be read. */
  public static final String SYSTEM_UNREADABLE_METADATA = "SYSTEM-003";

  /**
   * The names the system findings carry when no rule pack defines them, as when the linter is
   * switched off. The core pack defines all three.
   */
  private static final Map<String, String> SYSTEM_RULE_NAMES =
      Map.of(
          SYSTEM_FILE_PROCESSING, "File Processing Error",
          SYSTEM_CONFIGURATION, "Configuration Error",
          SYSTEM_UNREADABLE_METADATA, "Unreadable Metadata");

  private LinterConfig config;
  private EffectiveRuleSet effectiveRuleSet;

  /** The configuration file given to {@link #loadConfig(String)}, or null. */
  private File explicitConfigFile;

  /** The home folder of the project in use, {@code PROJECT_HOME}, or null. */
  private String projectHome;

  /** The root of exclude and suppress paths per folder, as {@link #projectRootFor} found it. */
  private final Map<Path, Optional<Path>> projectRoots = new ConcurrentHashMap<>();

  /** Whether a folder run lints metadata files too; null follows the Linter configuration. */
  private Boolean includeMetadata;

  /** Whether Hop's static checks run in place of the check() of each transform and action. */
  private boolean staticChecksOnly;

  /** What reports the findings of {@code hop schema --validate}, when the project asks for them. */
  private final HopSchemaCheckRunner schemaChecks = new HopSchemaCheckRunner();

  /**
   * Rules are not registered in code: they are resolved on demand from the rule registry, which
   * merges the installed YAML packs with the project's own hop-lint.yml.
   */
  public HopLinter() {
    // Nothing to set up; see ensureEffectiveRuleSet().
  }

  /** Load configuration from the configuration plugin */
  public void loadConfigFromPlugin() {
    log.logBasic("Loading linter configuration from rule registry");
    try {
      LinterConfigPlugin configPlugin = LinterConfigPlugin.getInstance();
      if (!configPlugin.isLinterEnabled()) {
        log.logBasic("Linter is disabled in configuration");
        this.config = new LinterConfig();
        this.effectiveRuleSet = new EffectiveRuleSet(List.of(), this.config);
        return;
      }
      applyEffectiveRuleSet(RuleRegistry.getInstance().resolveForCurrentProject());
    } catch (Exception e) {
      log.logError(
          "Error loading configuration from plugin, falling back to registry: " + e.getMessage(),
          e);
      loadDefaultConfig();
    }
  }

  /** Load default configuration when no config file is found */
  public void loadDefaultConfig() {
    log.logBasic("Loading default linter configuration from rule registry");
    applyEffectiveRuleSet(RuleRegistry.getInstance().resolve(null));
  }

  /**
   * Load configuration from a YAML file
   *
   * @param filePath Path to the hop-lint.yml configuration file
   * @throws IOException if the file cannot be read or parsed
   */
  public void loadConfig(String filePath) throws IOException {
    File configFile = new File(filePath);
    explicitConfigFile =
        configFile.exists() ? configFile.toPath().toAbsolutePath().normalize().toFile() : null;
    if (!configFile.exists()) {
      log.logBasic("Configuration file not found: " + filePath + ". Using rule packs only.");
      applyEffectiveRuleSet(RuleRegistry.getInstance().resolve(null));
      return;
    }
    try {
      applyEffectiveRuleSet(RuleRegistry.getInstance().resolve(configFile));
      log.logBasic("Loaded configuration from: " + filePath);
    } catch (LintConfigurationException e) {
      // Already names the file and says what is wrong with it.
      throw new IOException(e.getMessage(), e);
    } catch (Exception e) {
      log.logError("Failed to load configuration from: " + filePath, e);
      throw new IOException(
          "Failed to load configuration from: " + filePath + ": " + e.getMessage(), e);
    }
  }

  private void applyEffectiveRuleSet(EffectiveRuleSet resolved) {
    this.effectiveRuleSet = resolved;
    this.config = resolved.getConfig();
    projectRoots.clear();
    // Detailed, not basic: resolving happens on every lint of every file, and now on every
    // right-click that has to work out what the lint menu should offer.
    log.logDetailed(
        "Effective lint rules loaded: "
            + resolved.getRules().size()
            + " ("
            + resolved.getEnabledRules().size()
            + " enabled)");
  }

  private void ensureEffectiveRuleSet() {
    if (effectiveRuleSet == null) {
      applyEffectiveRuleSet(RuleRegistry.getInstance().resolve(null));
    }
  }

  /**
   * The rules in force for Hop's own verify remarks.
   *
   * <p>Every path that reports a native remark classifies it through this. A remark reported under
   * one rule id from the CLI and another from the canvas cannot be suppressed once for both: the
   * project writes the id it was shown, and {@link LintPolicy#isSuppressed} matches on it.
   *
   * <p>It is for native remarks alone. The blanket rule in the core pack names no plugin and no
   * message, so it matches every {@link ICheckResult} put in front of it — including a lint finding
   * that {@code toCheckResults} has turned into one, whose own rule id it would overwrite.
   */
  private NativeCheckClassifier nativeClassifier() {
    ensureEffectiveRuleSet();
    return new NativeCheckClassifier(effectiveRuleSet.getNativeVerifyRules());
  }

  /**
   * Hop's own verify remarks as lint findings, reported under the rules in force.
   *
   * @param remarks Hop's own remarks, and only those
   */
  public List<LintResult> fromNativeRemarks(List<ICheckResult> remarks, String fileName) {
    return LintCheckResultAdapter.fromCheckResults(remarks, fileName, nativeClassifier());
  }

  /**
   * Run the linter on a Hop project
   *
   * @param projectPath Path to the Hop project directory
   * @return List of all lint results found
   */
  public List<LintResult> run(String projectPath) {
    return run(projectPath, null, null);
  }

  /**
   * Run the linter on a Hop project with metadata provider and variables
   *
   * @param projectPath Path to the Hop project directory
   * @param metadataProvider The metadata provider (can be null)
   * @param variables The variables (can be null, will create default)
   * @return List of all lint results found
   */
  public List<LintResult> run(
      String projectPath, IHopMetadataProvider metadataProvider, IVariables variables) {
    return run(projectPath, metadataProvider, variables, null);
  }

  /**
   * Run the linter on a Hop project with metadata provider, variables, and progress callback
   *
   * @param projectPath Path to the Hop project directory
   * @param metadataProvider The metadata provider (can be null)
   * @param variables The variables (can be null, will create default)
   * @param progressCallback Callback to report progress (can be null)
   * @return List of all lint results found
   */
  public List<LintResult> run(
      String projectPath,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      ProgressCallback progressCallback) {
    // In order of preference:
    // 1. Project-specific hop-lint.yml file
    // 2. hop-lint.yml in the folder or a parent folder, up to the project root
    // 3. Configuration plugin settings
    // 4. Default configuration
    loadConfigurationForContext(new File(projectPath));
    return lintFolder(projectPath, metadataProvider, variables, progressCallback);
  }

  /**
   * Lint a folder with the configuration this linter has loaded, where {@link #run} loads the
   * folder's own. {@code hop lint --config} and the Run Linter action choose the configuration
   * themselves.
   *
   * @param progressCallback Callback to report progress (can be null)
   */
  public List<LintResult> lintFolder(
      String projectPath,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      ProgressCallback progressCallback) {
    List<LintResult> allResults = new ArrayList<>();
    long startTime = System.currentTimeMillis();

    if (variables == null) {
      variables = Variables.getADefaultVariableSpace();
    }
    // Lint Project in Hop Gui called this without an index, so the rules that need the whole
    // project (STRUCT-004 and STRUCT-005, unreferenced pipelines and workflows) were skipped there
    // while the CLI, which built its own, reported them.
    boolean ownIndex = false;
    if (!CustomRuleExecutor.hasProjectIndex()) {
      LintProjectIndex index = buildProjectIndex(projectPath, metadataProvider, variables);
      if (index != null) {
        CustomRuleExecutor.setProjectIndex(index);
        ownIndex = true;
      }
    }

    try {
      log.logBasic("Starting linter with project path: " + projectPath);

      // Find all .hpl and .hwf files in the project
      if (progressCallback != null) {
        progressCallback.updateProgress("Discovering files...", 0, 100);
      }

      long fileDiscoveryStart = System.currentTimeMillis();
      List<String> hopFilePaths = findLintableFiles(projectPath, includeMetadataInProjectLint());
      long fileDiscoveryTime = System.currentTimeMillis() - fileDiscoveryStart;
      log.logBasic(
          "Found "
              + hopFilePaths.size()
              + " Hop files to analyze (discovery took "
              + fileDiscoveryTime
              + "ms)");

      // Process each file
      long fileProcessingStart = System.currentTimeMillis();
      int processedFiles = 0;

      for (String filePath : hopFilePaths) {
        File file = new File(filePath);
        // Check for cancellation
        if (progressCallback != null && progressCallback.isCancelled()) {
          log.logBasic("Linting cancelled by user");
          break;
        }

        try {
          long fileStart = System.currentTimeMillis();
          List<LintResult> fileResults = processFile(file, metadataProvider, variables);
          allResults.addAll(fileResults);
          processedFiles++;

          // Update progress
          if (progressCallback != null) {
            int progressPercent = (processedFiles * 100) / hopFilePaths.size();
            progressCallback.updateProgress(
                "Processing file: "
                    + file.getName()
                    + " ("
                    + processedFiles
                    + "/"
                    + hopFilePaths.size()
                    + ")",
                processedFiles,
                hopFilePaths.size());
          }

          long fileTime = System.currentTimeMillis() - fileStart;
          if (fileTime > 100) { // Log slow files
            log.logDetailed(
                "Processed file: "
                    + file.getName()
                    + " ("
                    + fileTime
                    + "ms, "
                    + fileResults.size()
                    + " issues)");
          }

          // Progress logging every 50 files
          if (processedFiles % 50 == 0) {
            log.logBasic(
                "Progress: " + processedFiles + "/" + hopFilePaths.size() + " files processed");
          }

        } catch (Exception e) {
          log.logError(
              "Error processing file: " + file.getAbsolutePath() + " - " + e.getMessage(), e);

          // Add an error result for the file that couldn't be processed
          systemFinding(
                  SYSTEM_FILE_PROCESSING,
                  "Failed to process file: " + e.getMessage(),
                  file.getName(),
                  null)
              .ifPresent(allResults::add);
        }
      }

      long fileProcessingTime = System.currentTimeMillis() - fileProcessingStart;

      long totalTime = System.currentTimeMillis() - startTime;
      log.logBasic(
          "Linting completed in "
              + totalTime
              + "ms. Found "
              + allResults.size()
              + " issues. File processing: "
              + fileProcessingTime
              + "ms");

      if (progressCallback != null) {
        progressCallback.setComplete("Linting completed. Found " + allResults.size() + " issues.");
      }

    } catch (Exception e) {
      log.logError("Error during linting process: " + e.getMessage(), e);
      systemFinding(
              SYSTEM_CONFIGURATION, "Failed to complete linting: " + e.getMessage(), "system", null)
          .ifPresent(allResults::add);
    } finally {
      if (ownIndex) {
        CustomRuleExecutor.setProjectIndex(null);
      }
    }

    return allResults;
  }

  /**
   * The references in the project a lint target belongs to, for the rules that need the whole
   * project to answer.
   *
   * <p>The index covers {@code PROJECT_HOME} when the target lies inside it, so a folder or a file
   * is judged against everything that could call it, not only its neighbours. Outside a project a
   * folder is indexed on its own; a single file outside a project gets no index, and those rules
   * stay quiet rather than guess.
   *
   * @return the index, or null when the target has no project to index
   */
  public LintProjectIndex buildProjectIndex(
      String targetPath, IHopMetadataProvider metadataProvider, IVariables variables) {
    File target = new File(targetPath).getAbsoluteFile();
    String root = null;
    String projectHome = variables == null ? null : variables.getVariable("PROJECT_HOME");
    if (!Utils.isEmpty(projectHome) && LintPathUtils.isWithin(target, new File(projectHome))) {
      root = new File(projectHome).getAbsolutePath();
    } else if (target.isDirectory()) {
      root = target.getPath();
    }
    if (root == null) {
      return null;
    }
    LintProjectIndex index =
        LintProjectIndex.build(findHopFiles(root), metadataProvider, variables);
    log.logDetailed("Indexed " + index.getIndexedFiles().size() + " file(s) under " + root);
    return index;
  }

  /**
   * Find all .hpl and .hwf files in the project directory
   *
   * @param projectPath Path to the project directory
   * @return List of Hop file paths as strings
   */
  public List<String> findHopFiles(String projectPath) {
    return findLintableFiles(projectPath, false);
  }

  /** Find Hop pipelines/workflows and optionally project metadata JSON files. */
  public List<String> findLintableFiles(String projectPath, boolean includeMetadata) {
    List<String> lintableFiles = new ArrayList<>();
    Path projectDir = Paths.get(projectPath).toAbsolutePath();
    LintPolicy policy = getPolicy();

    try (Stream<Path> paths = Files.walk(projectDir, 10)) {
      lintableFiles =
          paths
              .filter(Files::isRegularFile)
              .filter(
                  path -> {
                    String fileName = path.getFileName().toString().toLowerCase();
                    if (fileName.endsWith(".hpl") || fileName.endsWith(".hwf")) {
                      return true;
                    }
                    return includeMetadata
                        && HopMetadataFileLoader.isMetadataJsonFile(path.toString());
                  })
              .filter(path -> !path.toString().contains("/.git/"))
              .filter(path -> !path.toString().contains("/target/"))
              .filter(path -> !path.toString().contains("/node_modules/"))
              // The project's own exclude: patterns, so generated or vendored files stay out
              // of the run rather than being reported and then ignored by hand.
              .filter(path -> !policy.isExcluded(path.toString(), projectDir))
              .map(Path::toString)
              .collect(java.util.stream.Collectors.toList());
    } catch (IOException e) {
      log.logError("Error walking project directory: " + projectPath, e);
    }

    int excluded = policy.getExcludes().size();
    if (excluded > 0) {
      log.logDetailed(
          "Applied " + excluded + " exclude pattern(s) while discovering files to lint");
    }

    return lintableFiles;
  }

  /** The project's exclude and suppress configuration, empty when none is set. */
  public LintPolicy getPolicy() {
    ensureEffectiveRuleSet();
    return effectiveRuleSet.getPolicy();
  }

  /** Lint a single file, loading configuration from the project or defaults. */
  public List<LintResult> lintFile(
      String filePath, IHopMetadataProvider metadataProvider, IVariables variables)
      throws HopException {
    File file = new File(filePath);
    if (!file.exists()) {
      throw new HopException("File not found: " + filePath);
    }
    loadConfigForFile(file);
    ensureConfigLoaded();
    return processFile(file, metadataProvider, variables);
  }

  /**
   * Load linter configuration using the same resolution order as project lint.
   *
   * @param context A file or directory used to locate hop-lint.yml in parent folders
   */
  public void loadConfigurationForContext(File context) {
    explicitConfigFile = null;
    try {
      if (isSwitchedOff()) {
        this.config = new LinterConfig();
        this.effectiveRuleSet = new EffectiveRuleSet(List.of(), this.config);
        return;
      }
      loadConfigurationStrictly(context);
    } catch (Exception e) {
      log.logError("Error loading linter configuration: " + e.getMessage(), e);
      loadDefaultConfig();
    }
  }

  /**
   * Load the configuration for a file or folder, and fail on a {@code hop-lint.yml} that cannot be
   * read instead of falling back to the default rules.
   *
   * <p>For {@code hop lint} and the Run Linter action: a run that passes on the default rules
   * because the project's own could not be read has passed for the wrong reason. For the same
   * reason they lint when the linter is switched off in the configuration: that switch is for Hop
   * Gui, and an explicit run that checks nothing would pass anything.
   *
   * @throws LintConfigurationException when the project's {@code hop-lint.yml} cannot be read
   */
  public void loadConfigurationStrictly(File context) {
    explicitConfigFile = null;
    applyEffectiveRuleSet(RuleRegistry.getInstance().resolveForContext(context, projectHome));
  }

  /** Whether the linter is switched off in Hop Gui's configuration. */
  private static boolean isSwitchedOff() {
    try {
      return !LinterConfigPlugin.getInstance().isLinterEnabled();
    } catch (Exception e) {
      // Plugin may not be initialized in CLI mode.
      return false;
    }
  }

  /** Load configuration for a file by searching upward for hop-lint.yml. */
  public void loadConfigForFile(File file) {
    loadConfigurationForContext(file);
  }

  private void ensureConfigLoaded() {
    ensureEffectiveRuleSet();
  }

  /** Process a single Hop file and run all enabled rules against it */
  public List<LintResult> processFile(
      File file, IHopMetadataProvider metadataProvider, IVariables variables) throws HopException {
    return processFile(file, null, metadataProvider, variables);
  }

  /**
   * Process a file, reading it from another file: the pre-commit hook lints the staged version of a
   * file, which can differ from the one on disk, but reports it as the file in the repository.
   *
   * @param content the file to read, or null to read {@code file}
   */
  public List<LintResult> processFile(
      File file, File content, IHopMetadataProvider metadataProvider, IVariables variables)
      throws HopException {
    String fileName = LintPathUtils.normalizePath(file.getAbsolutePath());
    log.logDetailed("Processing file: " + file.getName());
    ensureConfigLoaded();

    if (HopMetadataFileLoader.isMetadataJsonFile(fileName)) {
      HopMetadataFileLoader.MetadataLoad load =
          HopMetadataFileLoader.read(file, content, metadataProvider);

      if (load.isFailure()) {
        // Report it. A metadata file that cannot be read passes every rule, so staying quiet
        // here would let a corrupt connection be reported as a clean one.
        return systemFinding(
                SYSTEM_UNREADABLE_METADATA,
                "This metadata file could not be read, so no rule could be checked against"
                    + " it: "
                    + load.error(),
                fileName,
                LintSourceRef.metadata(HopMetadataFileLoader.metadataNameOf(file)))
            .map(List::of)
            .orElse(List.of());
      }
      if (load.object() == null) {
        return List.of();
      }
      return finalizeResults(
          runPolicyRules(load.object(), fileName), null, fileName, variables, metadataProvider);
    }

    Object hopObject = loadHopObject(file, content, metadataProvider, variables, fileName);
    if (hopObject == null) {
      return List.of();
    }

    List<LintResult> results = new ArrayList<>(runPolicyRules(hopObject, fileName));
    results.addAll(
        runSchemaChecks(file, content, hopObject, fileName, metadataProvider, variables));
    return finalizeResults(results, hopObject, fileName, variables, metadataProvider);
  }

  /**
   * The {@link HopSchemaCheckRunner#RULE_ID} findings of a saved pipeline or workflow file, with
   * the project's exclusions and suppressions applied. For Hop GUI, which lints a saved pipeline as
   * Verify does, from the loaded object, rather than through {@link #processFile}.
   *
   * @param hopObject the pipeline or workflow loaded from the file
   */
  public List<LintResult> lintSavedFileSchema(
      File file, Object hopObject, IHopMetadataProvider metadataProvider, IVariables variables) {
    String fileName = LintPathUtils.normalizePath(file.getAbsolutePath());
    loadConfigForFile(file);
    ensureConfigLoaded();
    List<LintResult> results =
        runSchemaChecks(file, null, hopObject, fileName, metadataProvider, variables);
    return results.isEmpty() ? results : applyPolicy(results, fileName);
  }

  /**
   * What {@code hop schema --validate} finds in the file, when the project switches {@link
   * HopSchemaCheckRunner#RULE_ID} on. The file is read again as it is written: the loaded pipeline
   * or workflow no longer holds what Hop didn't read.
   */
  private List<LintResult> runSchemaChecks(
      File file,
      File content,
      Object hopObject,
      String fileName,
      IHopMetadataProvider metadataProvider,
      IVariables variables) {
    CustomLintRule rule = getEffectiveRuleSet().findRule(HopSchemaCheckRunner.RULE_ID);
    if (rule == null || !rule.isEnabled()) {
      return List.of();
    }
    boolean pipeline = hopObject instanceof PipelineMeta;
    String name =
        pipeline ? ((PipelineMeta) hopObject).getName() : ((WorkflowMeta) hopObject).getName();
    try {
      byte[] xml = Files.readAllBytes((content != null ? content : file).toPath());
      return schemaChecks.run(xml, fileName, name, pipeline, rule, variables, metadataProvider);
    } catch (IOException | HopException | RuntimeException e) {
      // Reported rather than thrown: the file loaded, and the other rules' findings still count.
      log.logError("Could not validate " + fileName, e);
      return List.of(
          new LintResult(
                  rule.getId(),
                  rule.getName(),
                  Utils.isEmpty(rule.getSeverity()) ? "ERROR" : rule.getSeverity(),
                  "The file could not be validated: " + StringUtils.strip(e.getMessage()),
                  fileName,
                  pipeline ? LintSourceRef.pipeline(name) : LintSourceRef.workflow(name),
                  LintResult.Origin.LINT)
              .withRuleDetails(LintRuleDetails.of(rule)));
    }
  }

  /** Lint an already-loaded pipeline or workflow (used for open editor tabs). */
  public List<LintResult> lintHopObject(
      Object hopObject,
      String fileName,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    String normalizedPath = LintPathUtils.normalizePath(fileName);
    loadConfigurationForContext(new File(normalizedPath));
    ensureConfigLoaded();
    return finalizeResults(
        runPolicyRules(hopObject, normalizedPath),
        hopObject,
        normalizedPath,
        variables,
        metadataProvider);
  }

  /** Run YAML/custom policy rules against an already loaded pipeline or workflow object. */
  public List<LintResult> runPolicyRules(Object hopObject, String fileName) {
    return runPolicyRulesInternal(hopObject, fileName);
  }

  /**
   * Compute pipeline lint results the same way as Hop verify + {@link PipelineVerifyLintExtension}:
   * native {@code checkTransforms} remarks plus optional policy rules, then deduplicated.
   */
  public List<LintResult> lintPipelineLikeVerify(
      PipelineMeta pipelineMeta,
      String fileName,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    loadConfigurationForContext(new File(fileName));

    List<ICheckResult> remarks = new ArrayList<>();
    // Suppressed: this method adds the policy findings itself just below, so letting the verify
    // extension add them too would double every finding.
    LintVerifyReentrancy.runDrivenByLinter(
        () ->
            pipelineMeta.checkTransforms(
                remarks, false, new NullProgressMonitor(), variables, metadataProvider));

    List<LintResult> results = new ArrayList<>(fromNativeRemarks(remarks, fileName));

    if (shouldIncludeLintInPipelineVerify()) {
      // As they are, the way the command line reports them. Round tripping them through Hop's own
      // remarks would report each one as Hop's, under the source's name and with the rule id
      // prefixed to the message, and keep deduplication from telling the two apart.
      results.addAll(runPolicyRules(pipelineMeta, fileName));
    }

    return applyPolicy(results, fileName);
  }

  /** Compute workflow lint results the same way as workflow verify plus optional policy rules. */
  public List<LintResult> lintWorkflowLikeVerify(
      WorkflowMeta workflowMeta,
      String fileName,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    loadConfigurationForContext(new File(fileName));

    List<ICheckResult> remarks = new ArrayList<>();
    // Suppressed for the same reason as the pipeline path above.
    LintVerifyReentrancy.runDrivenByLinter(
        () ->
            workflowMeta.checkActions(
                remarks, false, new NullProgressMonitor(), variables, metadataProvider));

    List<LintResult> results = new ArrayList<>(fromNativeRemarks(remarks, fileName));

    if (shouldIncludeLintInWorkflowVerify()) {
      // As they are, for the same reason as the pipeline path above.
      results.addAll(runPolicyRules(workflowMeta, fileName));
    }

    return applyPolicy(results, fileName);
  }

  private boolean shouldIncludeLintInWorkflowVerify() {
    try {
      LinterConfigPlugin config = LinterConfigPlugin.getInstance();
      return config.isLinterEnabled() && config.isIncludeLintInWorkflowVerify();
    } catch (Exception e) {
      return true;
    }
  }

  private boolean shouldIncludeLintInPipelineVerify() {
    try {
      LinterConfigPlugin config = LinterConfigPlugin.getInstance();
      return config.isLinterEnabled() && config.isIncludeLintInPipelineVerify();
    } catch (Exception e) {
      return true;
    }
  }

  private static final class NullProgressMonitor implements IProgressMonitor {
    @Override
    public void beginTask(String task, int work) {
      // Progress is not reported
    }

    @Override
    public void done() {
      // Progress is not reported
    }

    @Override
    public void setTaskName(String name) {
      // Progress is not reported
    }

    @Override
    public void subTask(String name) {
      // Progress is not reported
    }

    @Override
    public boolean isCanceled() {
      return false;
    }

    @Override
    public void worked(int work) {
      // Progress is not reported
    }
  }

  private Object loadHopObject(
      File file,
      File content,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      String fileName)
      throws HopException {
    try {
      if (content != null) {
        return loadHopObjectFrom(content, file, metadataProvider, variables, fileName);
      }
      if (fileName.toLowerCase().endsWith(".hpl")) {
        return new PipelineMeta(file.getAbsolutePath(), metadataProvider, variables);
      }
      if (fileName.toLowerCase().endsWith(".hwf")) {
        return new WorkflowMeta(variables, file.getAbsolutePath(), metadataProvider);
      }
      log.logError("Unknown file type: " + fileName);
      return null;
    } catch (Exception e) {
      log.logError("Error loading file: " + fileName, e);
      throw new HopException("Failed to load file: " + fileName, e);
    }
  }

  /**
   * Load a pipeline or workflow from {@code content} as if it were {@code file}, so that the
   * filename, and the internal variables derived from it, are those of the file in the repository.
   */
  private static Object loadHopObjectFrom(
      File content,
      File file,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      String fileName)
      throws HopException {
    boolean pipeline = fileName.toLowerCase().endsWith(".hpl");
    if (!pipeline && !fileName.toLowerCase().endsWith(".hwf")) {
      log.logError("Unknown file type: " + fileName);
      return null;
    }
    Document document;
    try (InputStream inputStream = Files.newInputStream(content.toPath())) {
      document = XmlHandler.loadXmlFile(inputStream, null, false, false);
    } catch (IOException e) {
      throw new HopException("Could not read " + content, e);
    }
    String tag = pipeline ? PipelineMeta.XML_TAG : WorkflowMeta.XML_TAG;
    Node node = XmlHandler.getSubNode(document, tag);
    if (node == null) {
      throw new HopException("No <" + tag + "> element in " + fileName);
    }
    if (pipeline) {
      PipelineMeta pipelineMeta = new PipelineMeta();
      pipelineMeta.setMetadataProvider(metadataProvider);
      pipelineMeta.loadXml(node, file.getAbsolutePath(), metadataProvider, variables);
      return pipelineMeta;
    }
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setMetadataProvider(metadataProvider);
    workflowMeta.loadXml(node, file.getAbsolutePath(), metadataProvider, variables);
    return workflowMeta;
  }

  private List<LintResult> finalizeResults(
      List<LintResult> policyResults,
      Object hopObject,
      String fileName,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    List<LintResult> results = new ArrayList<>(policyResults);
    if (shouldIncludeNativeChecks() && hopObject != null) {
      results.addAll(
          HopNativeCheckRunner.runNativeChecks(
              hopObject,
              fileName,
              variables,
              metadataProvider,
              nativeClassifier(),
              staticChecksOnly));
    }
    // Suppressions are applied last, so they cover Hop's native remarks as well as policy
    // findings — a team accepting something should not have to care which produced it.
    return applyPolicy(results, fileName);
  }

  /**
   * Deduplicate, then apply the project's {@code exclude:} and {@code suppress:} configuration.
   *
   * <p>Every path that hands results to a caller ends here, the editor ones included. A decision
   * that only held on the command line would leave the finding on the canvas, which is where the
   * person who wrote it down is looking.
   */
  public List<LintResult> applyPolicy(List<LintResult> results, String fileName) {
    List<LintResult> deduplicated = LintResultDeduplicator.deduplicate(results);
    LintPolicy policy = getPolicy();
    if (policy.isEmpty()) {
      // Locating the project configuration walks the filesystem, and the editor lints on a
      // keystroke timer. Nothing is excluded or suppressed, so there is nothing to root against.
      LintResultsManager.getInstance().setMarkedElements(fileName, Set.of());
      return deduplicated;
    }

    Path projectRoot = projectRootFor(fileName);
    if (policy.isExcluded(fileName, projectRoot)) {
      // Nothing about this file is checked, so nothing about it is accepted either: marking a
      // transform as "findings ignored here" would claim a decision nobody made.
      LintResultsManager.getInstance().setMarkedElements(fileName, Set.of());
      // An excluded file is not linted, however the linter was asked to look at it: through the
      // project walk, through an open editor, or by name. Filtering the findings away here rather
      // than at each entry point is what keeps those answers the same.
      log.logDetailed("Not linting " + fileName + ": excluded by the project configuration");
      return List.of();
    }

    LintResultsManager.getInstance()
        .setMarkedElements(fileName, policy.markedElements(fileName, projectRoot));
    return policy.applySuppressions(deduplicated, projectRoot);
  }

  /**
   * Whether the project has accepted the findings on this transform or action.
   *
   * <p>Read from the configuration rather than from the last run's results: a menu has to be right
   * the first time it is opened, including on a file this session has not linted yet.
   */
  public boolean isMarkedElement(String fileName, String elementName) {
    LintPolicy policy = getPolicy();
    return !policy.getSuppressions().isEmpty()
        && policy.markedElements(fileName, projectRootFor(fileName)).contains(elementName);
  }

  /** Whether the project keeps this file out of linting entirely. */
  public boolean isExcluded(String fileName) {
    LintPolicy policy = getPolicy();
    return !policy.getExcludes().isEmpty() && policy.isExcluded(fileName, projectRootFor(fileName));
  }

  /**
   * Drop the accepted findings from a list of Hop's own verify remarks, in place.
   *
   * <p>Hop collects those itself, so they arrive here having passed no suppression. Removing them
   * keeps the verify tab, the Problems bar and the canvas telling the same story: a finding the
   * project has accepted is gone from all three, or from none.
   */
  public void removeSuppressed(List<ICheckResult> remarks, String fileName) {
    if (remarks == null || remarks.isEmpty()) {
      return;
    }
    LintPolicy policy = getPolicy();
    if (policy.getSuppressions().isEmpty()) {
      return;
    }
    // Resolved once: the project root is the same for every remark, and finding it walks the
    // filesystem.
    Path projectRoot = projectRootFor(fileName);
    // Classified like anywhere else: a suppression names the rule id the person was shown, so
    // reading the raw error code here would leave the finding on the canvas after they accepted
    // it in the report, or the other way round.
    NativeCheckClassifier classifier = nativeClassifier();
    remarks.removeIf(
        remark -> {
          LintResult result = LintCheckResultAdapter.fromCheckResult(remark, fileName, classifier);
          return result != null && policy.isSuppressed(result, projectRoot);
        });
  }

  /**
   * The directory that exclude and suppress patterns are relative to.
   *
   * <p>Patterns are written against project-relative paths so a configuration is portable between a
   * developer's machine and CI. The root is the folder holding the project's hop-lint.yml, which is
   * what the user means by "the project".
   *
   * <p>Remembered per folder for the life of this linter, which is one run: finding it stats a file
   * or two in every folder up to the project root, and a project lint asks for every file it lints,
   * which on a network drive adds up.
   */
  private Path projectRootFor(String fileName) {
    File file = new File(fileName);
    Path path = file.toPath().toAbsolutePath().normalize();
    Path directory = file.isDirectory() ? path : path.getParent();
    if (directory == null) {
      return null;
    }
    return projectRoots
        .computeIfAbsent(directory, key -> Optional.ofNullable(findProjectRoot(file, key)))
        .orElse(null);
  }

  private Path findProjectRoot(File file, Path directory) {
    File configFile =
        RuleRegistry.getInstance().findProjectYaml(file, projectHome, explicitConfigFile == null);
    if (configFile == null && isHopLintYmlAbove(explicitConfigFile, directory)) {
      // A hop-lint.yml above the project root, passed with --config or in the Run Linter action.
      configFile = explicitConfigFile;
    }
    if (configFile != null && configFile.getParentFile() != null) {
      return configFile.getParentFile().toPath().toAbsolutePath();
    }
    return null;
  }

  /** Whether this configuration file is the nearest hop-lint.yml in this folder or one above. */
  private static boolean isHopLintYmlAbove(File configFile, Path start) {
    if (configFile == null) {
      return false;
    }
    for (File directory = start.toFile();
        directory != null;
        directory = directory.getParentFile()) {
      File candidate = new File(directory, RuleRegistry.LINT_CONFIG_FILENAME);
      if (candidate.isFile()) {
        return candidate.equals(configFile);
      }
    }
    return false;
  }

  private boolean shouldIncludeNativeChecks() {
    try {
      return LinterConfigPlugin.getInstance().isIncludeNativeChecks();
    } catch (Exception e) {
      return true;
    }
  }

  /**
   * @param staticChecksOnly whether {@link #processFile} runs only the checks that connect to
   *     nothing and run nothing, in place of the check() of each transform and action
   */
  public void setStaticChecksOnly(boolean staticChecksOnly) {
    this.staticChecksOnly = staticChecksOnly;
  }

  /**
   * @param includeMetadata whether a folder run lints metadata files too, or null to follow the
   *     Linter configuration
   */
  public void setIncludeMetadata(Boolean includeMetadata) {
    this.includeMetadata = includeMetadata;
  }

  /**
   * @param projectHome the home folder of the project in use, {@code PROJECT_HOME}, or null. The
   *     search for a hop-lint.yml stops there, which covers a project whose configuration file has
   *     a name of its own. Set it before loading the configuration.
   */
  public void setProjectHome(String projectHome) {
    this.projectHome = projectHome;
    projectRoots.clear();
  }

  private boolean includeMetadataInProjectLint() {
    if (includeMetadata != null) {
      return includeMetadata;
    }
    try {
      return LinterConfigPlugin.getInstance().isPreCommitIncludeMetadata();
    } catch (Exception e) {
      return true;
    }
  }

  private List<LintResult> runPolicyRulesInternal(Object hopObject, String fileName) {
    List<LintResult> results = new ArrayList<>();
    ensureEffectiveRuleSet();
    // A rule is handed one transform at a time, and a transform does not know its pipeline. This
    // is how a rule about the way an element is connected can be answered, and so report the
    // element rather than the file.
    CustomRuleExecutor.setSubject(hopObject);
    try {
      for (CustomLintRule customRule : effectiveRuleSet.getEnabledPolicyRules()) {
        List<LintResult> customResults =
            CustomRuleExecutor.executeRule(customRule, hopObject, fileName);
        results.addAll(customResults);
        log.logDetailed(
            "Custom rule "
                + customRule.getName()
                + " found "
                + customResults.size()
                + " issues in "
                + fileName);

        if (customRule.getTarget() == RuleTarget.TRANSFORM && hopObject instanceof PipelineMeta) {
          PipelineMeta pipelineMeta = (PipelineMeta) hopObject;
          for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
            results.addAll(CustomRuleExecutor.executeRule(customRule, transformMeta, fileName));
          }
        }

        if (customRule.getTarget() == RuleTarget.ACTION && hopObject instanceof WorkflowMeta) {
          WorkflowMeta workflowMeta = (WorkflowMeta) hopObject;
          for (ActionMeta actionMeta : workflowMeta.getActions()) {
            results.addAll(CustomRuleExecutor.executeRule(customRule, actionMeta, fileName));
          }
        }

        if (customRule.getTarget() == RuleTarget.HOP && hopObject instanceof PipelineMeta) {
          PipelineMeta pipelineMeta = (PipelineMeta) hopObject;
          for (PipelineHopMeta pipelineHop : pipelineMeta.getPipelineHops()) {
            results.addAll(CustomRuleExecutor.executeRule(customRule, pipelineHop, fileName));
          }
        }

        if (customRule.getTarget() == RuleTarget.HOP && hopObject instanceof WorkflowMeta) {
          WorkflowMeta workflowMeta = (WorkflowMeta) hopObject;
          for (WorkflowHopMeta workflowHop : workflowMeta.getWorkflowHops()) {
            results.addAll(CustomRuleExecutor.executeRule(customRule, workflowHop, fileName));
          }
        }
      }
    } catch (Exception e) {
      log.logError("Error executing custom rules on file " + fileName + ": " + e.getMessage(), e);
    } finally {
      CustomRuleExecutor.setSubject(null);
    }
    return results;
  }

  /**
   * A finding about the run itself, such as a file that could not be read, with the name and
   * severity the rule packs and the project give it.
   *
   * <p>These were hardcoded at ERROR, so a project could neither see them in the rule list nor
   * change their severity.
   *
   * @param ruleId one of the {@code SYSTEM_} ids
   * @return the finding, or empty when the project switched the rule off
   */
  public Optional<LintResult> systemFinding(
      String ruleId, String message, String fileName, LintSourceRef source) {
    String name = SYSTEM_RULE_NAMES.getOrDefault(ruleId, ruleId);
    String severity = "ERROR";
    CustomLintRule rule = getEffectiveRuleSet().findRule(ruleId);
    if (rule != null) {
      if (!rule.isEnabled()) {
        return Optional.empty();
      }
      name = Utils.isEmpty(rule.getName()) ? name : rule.getName();
      severity = Utils.isEmpty(rule.getSeverity()) ? severity : rule.getSeverity();
    }
    return Optional.of(
        new LintResult(ruleId, name, severity, message, fileName, source, LintResult.Origin.LINT));
  }

  public EffectiveRuleSet getEffectiveRuleSet() {
    ensureEffectiveRuleSet();
    return effectiveRuleSet;
  }

  /**
   * Generate a summary of results by rule
   *
   * @param results All lint results
   * @return Map of rule ID to summary info
   */
  public Map<String, RuleSummary> generateRuleSummary(List<LintResult> results) {
    Map<String, RuleSummary> summary = new HashMap<>();

    for (LintResult result : results) {
      String ruleId = result.getRuleId();
      RuleSummary ruleSummary = summary.computeIfAbsent(ruleId, k -> new RuleSummary(ruleId));

      if ("ERROR".equals(result.getSeverity())) {
        ruleSummary.incrementErrors();
      } else if ("WARNING".equals(result.getSeverity())) {
        ruleSummary.incrementWarnings();
      } else {
        ruleSummary.incrementOther();
      }
    }

    return summary;
  }

  /** Inner class to hold rule summary information */
  public static class RuleSummary {
    private final String ruleId;
    private int errors = 0;
    private int warnings = 0;
    private int other = 0;

    public RuleSummary(String ruleId) {
      this.ruleId = ruleId;
    }

    public void incrementErrors() {
      errors++;
    }

    public void incrementWarnings() {
      warnings++;
    }

    public void incrementOther() {
      other++;
    }

    public String getRuleId() {
      return ruleId;
    }

    public int getErrors() {
      return errors;
    }

    public int getWarnings() {
      return warnings;
    }

    public int getOther() {
      return other;
    }

    public int getTotal() {
      return errors + warnings + other;
    }

    @Override
    public String toString() {
      StringBuilder sb = new StringBuilder();
      sb.append(ruleId).append(": ").append(getTotal());

      if (errors > 0 || warnings > 0 || other > 0) {
        sb.append(" (");
        boolean first = true;
        if (errors > 0) {
          sb.append(errors).append(" error").append(errors > 1 ? "s" : "");
          first = false;
        }
        if (warnings > 0) {
          if (!first) sb.append(", ");
          sb.append(warnings).append(" warning").append(warnings > 1 ? "s" : "");
          first = false;
        }
        if (other > 0) {
          if (!first) sb.append(", ");
          sb.append(other).append(" other");
        }
        sb.append(")");
      }

      return sb.toString();
    }
  }

  // Database connection deduplication logic moved to custom rule executor
  // Connections are now checked via custom rules targeting DATABASE_CONNECTION

  /**
   * Get the current configuration
   *
   * @return Current linter configuration
   */
  public LinterConfig getConfig() {
    return config;
  }

  /**
   * Check if a rule is enabled
   *
   * @param ruleId The rule ID
   * @return true if the rule is enabled, false otherwise
   */
  public boolean isRuleEnabled(String ruleId) {
    if (config == null) {
      return false;
    }
    return config.isRuleEnabled(ruleId);
  }

  /**
   * Get parameters for a specific rule
   *
   * @param ruleId The rule ID
   * @return Map of rule parameters, or null if rule not found
   */
  public Map<String, Object> getRuleParameters(String ruleId) {
    if (config == null) {
      return null;
    }
    return config.getRuleParameters(ruleId);
  }
}
