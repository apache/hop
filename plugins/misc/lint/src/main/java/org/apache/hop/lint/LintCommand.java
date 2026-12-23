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
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.DefaultLogLevel;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.lint.registry.EffectiveRuleSet;
import org.apache.hop.lint.registry.RuleRegistry;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataUtil;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * {@code hop lint} - run the Hop linter over a file, a folder or a project.
 *
 * <p>Static analysis only: pipelines, workflows and metadata are read, never run, so this is safe
 * to use as a build step.
 */
@Getter
@Setter
@Command(
    name = "lint",
    mixinStandardHelpOptions = true,
    versionProvider = HopVersionProvider.class,
    description =
        "Check pipelines, workflows and metadata against the lint rules. Exits 1 when a finding "
            + "reaches the --fail-on threshold (ERROR by default) or warnings exceed "
            + "--max-warnings.")
@HopCommand(id = "lint", description = "Check Hop files against the lint rules")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class LintCommand implements Callable<Integer>, IHopCommand, IHasHopMetadataProvider {
  private static final String CONST_PROJECT_HOME = "PROJECT_HOME";

  // Deliberately no static ILogChannel field here. Touching LogChannel loads Hop's configuration
  // during class initialisation, which prints to stdout before main() gets a chance to run — and
  // that line lands at the top of an otherwise valid SARIF or JSON document.

  @Parameters(
      index = "0",
      arity = "0..1",
      paramLabel = "<file|directory>",
      description = "What to lint. Defaults to the current directory.")
  private String target;

  @Option(
      names = {"-v", "--verbose"},
      description = "Report in more detail")
  private boolean verbose;

  @Option(
      names = {"-q", "--quiet"},
      description = "Report findings only, leaving out the summary")
  private boolean quiet;

  @Option(
      names = {"-c", "--config"},
      paramLabel = "<file>",
      description = "Use this hop-lint.yml instead of the one in the project root")
  private String configFile;

  @Option(
      names = {"-o", "--output"},
      paramLabel = "<file>",
      description = "Write the report to this file instead of stdout")
  private String outputFile;

  @Option(
      names = {"-s", "--severity"},
      paramLabel = "<severity>",
      description =
          "Report only findings at this severity or above: ${COMPLETION-CANDIDATES}. Narrows the "
              + "report only; --fail-on decides the exit code.")
  private LintSeverity.Level severityFilter;

  @Option(
      names = "--fail-on",
      paramLabel = "<severity>",
      description =
          "Exit 1 when a finding reaches this severity: ERROR, WARNING, INFO or NONE. Default:"
              + " ${DEFAULT-VALUE}.")
  private String failOn = "ERROR";

  @Option(
      names = {"-f", "--format"},
      paramLabel = "<format>",
      description = "Report format: ${COMPLETION-CANDIDATES}. Default: ${DEFAULT-VALUE}.")
  private LintReportFormat format = LintReportFormat.TEXT;

  @Option(
      names = "--max-warnings",
      paramLabel = "<n>",
      description = "Exit 1 when more than this many warnings are reported")
  private int maxWarnings = -1;

  @Option(
      names = "--include-metadata",
      negatable = true,
      defaultValue = "true",
      fallbackValue = "true",
      description =
          "Lint the metadata files in a folder too, such as connections. On by default; "
              + "--no-include-metadata lints pipelines and workflows only.")
  private boolean includeMetadata = true;

  @Option(
      names = {"-l", "--list-rules"},
      description = "Print the effective rule set, with the pack each rule came from, and exit")
  private boolean listRules;

  /** How the last run was set up and how it ended, for the SARIF report; null before a run. */
  private LintInvocation invocation;

  @Option(
      names = "--list-fields",
      paramLabel = "<plugin-id>",
      description =
          "Print the field names a rule can use for this transform or action plugin id, and exit")
  private String listFieldsFor;

  @Option(
      names = "--list-metadata-types",
      description = "Print the metadata type keys this installation has registered, and exit")
  private boolean listMetadataTypes;

  @Option(
      names = "--baseline",
      paramLabel = "<file>",
      description = "Report only findings which are not in this baseline")
  private String baselineFile;

  @Option(
      names = "--write-baseline",
      paramLabel = "<file>",
      description = "Record the current findings as accepted in this file, and exit")
  private String writeBaselineFile;

  @Option(
      names = "--install-hook",
      description = "Write a git pre-commit hook into .git/hooks, and exit")
  private boolean installHook;

  @Option(names = "--pre-commit", hidden = true, description = "Used by the generated git hook")
  private boolean preCommitMode;

  @Option(
      names = "--staged-file",
      hidden = true,
      paramLabel = "<file>",
      description = "Used by the generated git hook: the list of staged files to lint")
  private String stagedFileList;

  private CommandLine cmd;
  private IVariables commandVariables;
  private MultiMetadataProvider metadataProvider;

  /** Whether -j, -e or a default project enabled a project, whose metadata then applies. */
  private boolean projectEnabled;

  /** Whether the project was asked for with -j or -e, here or on the hop command itself. */
  private boolean projectChosen;

  /** The variables as they were before a project was enabled, to fall back to. */
  private IVariables variablesBeforeProject;

  private boolean prepared;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.commandVariables = variables;
    this.metadataProvider = metadataProvider;
    // The hand-rolled parser upper-cased these, so "--severity warning" has to keep working.
    cmd.setCaseInsensitiveEnumValuesAllowed(true);
    // -j and -e, from the projects plugin, as hop run and the other commands have them.
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_LINT);
  }

  // The stack trace is only printed when the user asks for it with --verbose
  @SuppressWarnings("java:S4507")
  @Override
  public Integer call() {
    // Hop's console logging writes to the stdout it saw at start-up, not to System.out, so moving
    // System.out does not move it. Stdout carries the report, which a CI job redirects to a file or
    // pipes to jq; everything else goes to stderr.
    PrintStream logOut = HopLogStore.OriginalSystemOut;
    HopLogStore.OriginalSystemOut = HopLogStore.OriginalSystemErr;
    try {
      return run();
    } catch (Exception e) {
      System.err.println("Error: " + e.getMessage());
      if (verbose) {
        e.printStackTrace();
      }
      return 1;
    } finally {
      HopLogStore.OriginalSystemOut = logOut;
    }
  }

  private int run() throws Exception {
    resolvePathOptions();
    // Refused before anything runs: a typo here used to read as ERROR and pass a build with
    // warnings.
    LintSeverity.parseFailOn(failOn);

    if (installHook) {
      installGitHook();
      return 0;
    }

    if (preCommitMode) {
      return runPreCommit();
    }

    if (!Utils.isEmpty(listFieldsFor)) {
      prepare();
      return printFields(listFieldsFor);
    }

    if (listMetadataTypes) {
      prepare();
      return printMetadataTypes();
    }

    if (listRules) {
      prepare();
      printRuleList();
      return 0;
    }

    if (Utils.isEmpty(target)) {
      target = resolveAgainstOrigin(System.getProperty("target"));
    }
    if (Utils.isEmpty(target)) {
      target = userDirectory();
    }

    // A machine-readable report piped to another tool has to be the only thing on stdout, and
    // Hop writes to stdout on its own account during start-up. Divert stdout to stderr for the
    // duration of the run and restore it just to emit the report.
    PrintStream stdout = System.out;
    boolean reportOwnsStdout = format != LintReportFormat.TEXT && outputFile == null;
    if (reportOwnsStdout) {
      System.setOut(System.err);
    }

    try {
      printRunHeader(target);
      prepare();
      applyProjectTo(target);

      LintRun.Outcome outcome = lint(target);
      List<LintResult> results = outcome.getResults();

      if (writeBaselineFile != null) {
        // Written before the severity filter: baselining a filtered run would mark
        // everything it hid as new on the next unfiltered one.
        Path baselinePath = Paths.get(writeBaselineFile);
        LintBaseline.write(baselinePath, results, reportBaseDirectory());
        if (reportOwnsStdout) {
          System.setOut(stdout);
        }
        System.out.println(
            "Recorded "
                + results.size()
                + " finding(s) as accepted in "
                + writeBaselineFile
                + ". Future runs report only what is new.");
        return 0;
      }

      // --severity narrows what is printed, never what fails the build. Deciding the exit
      // code from the filtered list would mean "--severity WARNING" exits 0 on a project full
      // of errors, which is exactly the sort of quiet pass a linter exists to prevent.
      if (outcome.isFailedOnWarnings() && !outcome.isFailedOnSeverity() && !quiet) {
        System.err.println(
            "Failing: "
                + outcome.count(LintSeverity.Level.WARNING)
                + " warnings exceeds --max-warnings "
                + maxWarnings
                + ".");
      }

      if (reportOwnsStdout) {
        System.setOut(stdout);
      }
      report(results, outcome.isFailed());
      return outcome.isFailed() ? 1 : 0;
    } finally {
      System.setOut(stdout);
    }
  }

  /**
   * Apply {@code --severity}, which narrows the report only, to the severity given and above:
   * {@code -s WARNING} on a project with errors has to show the errors.
   */
  List<LintResult> filterForDisplay(List<LintResult> results) {
    return LintRun.filterForDisplay(results, severityFilter);
  }

  /**
   * Lint the target the way the Run Linter action does, and report the baseline's effect.
   *
   * <p>Everything that decides the findings and the exit code is in {@link LintRun}, so the two
   * cannot drift apart.
   */
  private LintRun.Outcome lint(String targetPath) throws Exception {
    File targetFile = new File(targetPath);
    LintRun run = new LintRun();
    run.setTarget(targetFile);
    run.setIncludeMetadata(includeMetadata);
    run.setConfigFile(configFile == null ? null : new File(configFile));
    run.setSeverityFilter(severityFilter);
    run.setFailOn(LintSeverity.parseFailOn(failOn));
    run.setMaxWarnings(maxWarnings);
    run.setBaseline(readBaseline());

    if (verbose) {
      System.out.println(
          configFile != null
              ? "Using configuration: " + configFile
              : "Loading linter configuration for: " + targetPath);
      System.out.println(
          (targetFile.isFile() ? "Linting file: " : "Linting directory: ") + targetPath);
    }

    run.setBaselineName(baselineFile);

    IVariables variables = variables();
    LintRun.Outcome outcome =
        run.execute(resolveMetadataProvider(targetFile, variables), variables);
    invocation = run.invocation(outcome);

    if (run.getBaseline() != null) {
      printBaselineNote(outcome.getBaselineHidden(), outcome.getBaselineStale());
    }
    return outcome;
  }

  /** Say how many findings the baseline hid, and how many of its entries no longer occur. */
  private void printBaselineNote(int hidden, int stale) {
    if (quiet) {
      return;
    }
    StringBuilder note = new StringBuilder();
    note.append("Baseline: ").append(hidden).append(" accepted finding(s) hidden");
    if (stale > 0) {
      note.append(", ")
          .append(stale)
          .append(" baseline entr(y/ies) no longer occur and can be removed");
    }
    System.err.println(note + ".");
  }

  /**
   * The baseline given with {@code --baseline}, or null.
   *
   * <p>A missing baseline file is an error rather than an empty baseline: silently treating every
   * finding as new would fail a build for the wrong reason, and silently treating none as new would
   * pass one that should have failed.
   */
  private LintBaseline readBaseline() throws IOException {
    if (baselineFile == null) {
      return null;
    }
    Path path = Paths.get(baselineFile);
    if (!Files.isRegularFile(path)) {
      throw new IOException(
          "Baseline file not found: " + baselineFile + ". Create it with --write-baseline.");
    }
    return LintBaseline.read(path);
  }

  /**
   * Print the report after {@code --severity}, and say what that left out, the way the baseline
   * does. Hiding findings without a word made a failing run read "No lint issues found."
   */
  private void report(List<LintResult> results, boolean failing) {
    List<LintResult> shown = filterForDisplay(results);
    int hidden = results.size() - shown.size();
    if (hidden > 0 && !quiet) {
      System.err.println(hidden + " finding(s) below " + severityFilter + " hidden by --severity.");
      LintSeverity.FailOn threshold = LintSeverity.parseFailOn(failOn);
      if (failing
          && shown.stream()
              .noneMatch(r -> LintSeverity.meetsFailOnThreshold(r.getSeverity(), threshold))) {
        System.err.println(
            "Failing: the findings at --fail-on "
                + failOn
                + " are below --severity "
                + severityFilter
                + " and not shown.");
      }
    }
    outputResults(shown, hidden);
  }

  /** Hide the findings a project has already accepted, so a run reports only what is new. */
  private List<LintResult> applyBaseline(List<LintResult> results) throws IOException {
    LintBaseline baseline = readBaseline();
    if (baseline == null) {
      return results;
    }
    List<LintResult> fresh = baseline.filter(results, reportBaseDirectory());
    printBaselineNote(
        results.size() - fresh.size(), baseline.countStaleEntries(results, reportBaseDirectory()));
    return fresh;
  }

  private static int parseMaxWarnings(String value) {
    try {
      int parsed = Integer.parseInt(value.trim());
      if (parsed < 0) {
        throw new IllegalArgumentException("--max-warnings must be zero or greater");
      }
      return parsed;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("--max-warnings expects a number, got: " + value);
    }
  }

  /** Print the effective rule set, which is the merge of every installed pack plus overrides. */
  /**
   * Print the metadata keys this installation registers, which are the values a rule names in
   * {@code appliesTo} and the folder names under {@code metadata/}.
   *
   * <p>Worth having because guessing is easy to get wrong: Hop servers live under {@code server},
   * not {@code hop-server}, and a rule scoped to a key that does not exist matches nothing at all.
   */
  private int printMetadataTypes() {
    try {
      String targetPath = Utils.isEmpty(target) ? userDirectory() : target;
      applyProjectTo(targetPath);
      IVariables variables = variables();
      IHopMetadataProvider provider = resolveMetadataProvider(new File(targetPath), variables);
      if (provider == null) {
        System.err.println("No metadata provider available; cannot list metadata types.");
        return 1;
      }

      String[] keys = HopMetadataUtil.getHopMetadataKeys(provider);
      System.out.println("Metadata types registered (" + keys.length + "):");
      System.out.println();
      for (String key : keys) {
        System.out.println("  " + key);
      }
      System.out.println();
      System.out.println(
          "Use a key in a rule's appliesTo with target: METADATA. Files are read from"
              + " metadata/<key>/<name>.json.");
      return 0;
    } catch (Exception e) {
      System.err.println("Could not list metadata types: " + e.getMessage());
      return 1;
    }
  }

  /**
   * Print the field names a rule can use against a given transform or action plugin.
   *
   * <p>Worth having because the alternative is guessing: an unscoped rule naming a field which does
   * not exist simply matches nothing, which reads exactly like a clean result.
   *
   * @param pluginId the transform or action plugin id, as it appears in a rule's appliesTo
   * @return the exit code
   */
  private int printFields(String pluginId) {
    PluginRegistry registry = PluginRegistry.getInstance();
    IPlugin plugin = registry.getPlugin(TransformPluginType.class, pluginId);
    String kind = "transform";
    if (plugin == null) {
      plugin = registry.getPlugin(ActionPluginType.class, pluginId);
      kind = "action";
    }
    if (plugin == null) {
      System.err.println(
          "No transform or action plugin with id '"
              + pluginId
              + "'. The id is the one used in a rule's appliesTo.");
      return 1;
    }

    Object meta;
    try {
      meta = registry.loadClass(plugin);
    } catch (Exception e) {
      System.err.println("Could not load " + kind + " '" + pluginId + "': " + e.getMessage());
      return 1;
    }

    Map<String, String> byName = new TreeMap<>();
    for (Field field : CustomRuleExecutor.getAllFields(meta.getClass())) {
      if (Modifier.isStatic(field.getModifiers())) {
        continue;
      }
      String serialised = CustomRuleExecutor.serialisedNameOf(field);
      String type = field.getType().getSimpleName();
      if (serialised != null) {
        byName.put(serialised, type);
      }
      // The Java field name resolves too, as a fallback, so list it when it differs. Only for
      // fields the plugin itself declares: listing the plumbing every meta inherits (log, lock,
      // parentTransformMeta) would bury the handful of names a rule actually wants.
      if (serialised != null || field.getDeclaringClass().equals(meta.getClass())) {
        byName.putIfAbsent(field.getName(), type);
      }
    }

    System.out.println(
        "Fields on " + kind + " '" + pluginId + "' (" + byName.size() + "), for targetField:");
    System.out.println();
    for (Map.Entry<String, String> entry : byName.entrySet()) {
      System.out.printf("  %-40s %s%n", entry.getKey(), entry.getValue());
    }
    System.out.println();
    // hasDefaultName and the like are worked out by the linter, not read from the plugin, and
    // were missing from this list although a rule can use them on any transform or action.
    Map<String, String> common =
        "transform".equals(kind)
            ? CustomRuleExecutor.TRANSFORM_FIELDS
            : CustomRuleExecutor.ACTION_FIELDS;
    System.out.println("Fields on every " + kind + ":");
    System.out.println();
    for (Map.Entry<String, String> entry : common.entrySet()) {
      System.out.printf("  %-40s %s%n", entry.getKey(), entry.getValue());
    }
    System.out.println();
    System.out.println(
        "Nested values are reached with a dotted path, for example fileSettings.fileName.");
    return 0;
  }

  private void printRuleList() {
    // Resolve for the target, not the working directory: the effective set is what the project
    // being linted would use, and "why did my rule not fire" is the question this answers.
    String context = Utils.isEmpty(target) ? userDirectory() : target;
    EffectiveRuleSet ruleSet =
        configFile != null
            ? RuleRegistry.getInstance().resolve(new File(configFile))
            : RuleRegistry.getInstance()
                .resolveForContext(new File(context), variables().getVariable(CONST_PROJECT_HOME));

    List<CustomLintRule> rules = new ArrayList<>(ruleSet.getRules());
    rules.sort(Comparator.comparing(CustomLintRule::generateRuleId));

    System.out.println("Effective lint rules (" + rules.size() + "):");
    System.out.println();
    for (CustomLintRule rule : rules) {
      System.out.printf(
          "  %-20s %-8s %-9s %-12s %s%n",
          rule.generateRuleId(),
          rule.isEnabled() ? "enabled" : "disabled",
          rule.getSeverity(),
          rule.getPackId(),
          rule.getName());
      if (verbose && !Utils.isEmpty(rule.getDescription())) {
        System.out.println("      " + rule.getDescription());
      }
    }
  }

  private int runPreCommit() throws Exception {
    String envFailOn = System.getenv("HOP_LINT_FAIL_ON");
    if (!Utils.isEmpty(envFailOn)) {
      failOn = envFailOn.trim().toUpperCase();
      LintSeverity.parseFailOn(failOn);
    }

    if (Utils.isEmpty(stagedFileList)) {
      throw new IllegalArgumentException("--pre-commit requires --staged-file <path>");
    }

    prepare();
    List<PreCommitLintService.StagedFile> stagedFiles =
        PreCommitLintService.readStagedFiles(stagedFileList, new File(userDirectory()));
    if (stagedFiles.isEmpty()) {
      if (!quiet) {
        System.out.println("No staged Hop files to lint.");
      }
      return 0;
    }
    File firstFile = stagedFiles.get(0).file();

    // As strict as a plain run: a commit is not checked against default rules because the
    // project's hop-lint.yml or an installed pack could not be read.
    LintRun.checkRulePacks();
    HopLinter linter = new HopLinter();
    linter.setProjectHome(variables().getVariable(CONST_PROJECT_HOME));
    linter.loadConfigurationStrictly(firstFile);

    // The lint target for path-relative purposes is the project the staged files live in.
    target = projectRootOf(firstFile);
    applyProjectTo(firstFile.getPath());

    IVariables variables = variables();
    // Without a metadata provider a pipeline will not load at all, and connection rules cannot
    // resolve — the hook would pass commits it should have blocked.
    IHopMetadataProvider metadataProvider = resolveMetadataProvider(firstFile, variables);

    // A file the project excludes should not block a commit either.
    List<PreCommitLintService.StagedFile> toLint = new ArrayList<>();
    for (PreCommitLintService.StagedFile staged : stagedFiles) {
      if (linter.getPolicy().isExcluded(staged.file().getAbsolutePath(), reportBaseDirectory())) {
        if (verbose) {
          System.out.println("Skipping excluded file: " + staged.file());
        }
        continue;
      }
      toLint.add(staged);
    }
    if (toLint.isEmpty()) {
      if (!quiet) {
        System.out.println("No staged Hop files to lint.");
      }
      return 0;
    }

    PreCommitLintService.Result result =
        PreCommitLintService.lintStagedFiles(
            toLint, LintSeverity.parseFailOn(failOn), variables, metadataProvider, true);

    // The baseline matters most here: touching a legacy file would otherwise block the commit
    // on findings that were already there before the change.
    List<LintResult> results = applyBaseline(result.getResults());

    report(results, shouldFail(results, LintSeverity.parseFailOn(failOn)));

    if (shouldFail(results, LintSeverity.parseFailOn(failOn))) {
      long blocking =
          results.stream()
              .filter(
                  r ->
                      LintSeverity.meetsFailOnThreshold(
                          r.getSeverity(), LintSeverity.parseFailOn(failOn)))
              .count();
      if (!quiet) {
        System.err.println(
            "Pre-commit lint failed: "
                + blocking
                + " blocking issue(s) at "
                + failOn
                + " threshold.");
      }
      return 1;
    }
    return 0;
  }

  /** The project folder a staged file belongs to, used to root relative paths. */
  private String projectRootOf(File staged) {
    File metadataFolder = findMetadataFolder(staged);
    if (metadataFolder != null && metadataFolder.getParentFile() != null) {
      return metadataFolder.getParentFile().getAbsolutePath();
    }
    File parent = staged.isDirectory() ? staged : staged.getParentFile();
    return parent != null ? parent.getAbsolutePath() : userDirectory();
  }

  private boolean shouldFail(List<LintResult> results, LintSeverity.FailOn threshold) {
    return LintRun.meetsFailOn(results, threshold);
  }

  private void printRunHeader(String targetPath) {
    if (quiet || format != LintReportFormat.TEXT) {
      return;
    }
    System.out.println("Apache Hop Lint Checker CLI");
    System.out.println("Target: " + targetPath);
    if (configFile != null) {
      System.out.println("Config: " + configFile);
    }
    if (outputFile != null) {
      System.out.println("Output: " + outputFile);
    }
    if (severityFilter != null) {
      System.out.println("Severity Filter: " + severityFilter);
    }
    System.out.println();
  }

  /**
   * Start Hop and apply {@code -j} / {@code -e}, once.
   *
   * <p>Without this the run used an empty set of variables: a Get File Names transform reading
   * {@code ${JDBC_PROPERTIES_FOLDER}} from the project's environment reported "No files can be
   * found to read", where Verify in Hop Gui, with the environment active, was clean. As with {@code
   * hop run}, the default project and environment from hop-config.json are enabled when neither
   * option is given; {@link #applyProjectTo} then decides whether they apply to what is linted.
   */
  private void prepare() throws HopException {
    if (prepared) {
      return;
    }
    prepared = true;
    initializeHopEnvironment();
    if (cmd == null) {
      return;
    }
    IVariables variables = variables();
    // "hop -j x lint" enables the project before this command runs, and leaves its name behind.
    projectChosen =
        !Utils.isEmpty(variables.getVariable("HOP_PROJECT_NAME"))
            || optionGiven("-j", "--project", "-e", "--environment");
    variablesBeforeProject = new Variables();
    variablesBeforeProject.copyFrom(variables);
    for (Object mixin : cmd.getMixins().values()) {
      if (mixin instanceof IConfigOptions options
          && options.handleOption(LogChannel.GENERAL, this, variables)) {
        projectEnabled = true;
      }
    }
  }

  private boolean optionGiven(String... names) {
    CommandLine.ParseResult parseResult = cmd.getParseResult();
    if (parseResult == null) {
      return false;
    }
    for (String name : names) {
      if (parseResult.hasMatchedOption(name)) {
        return true;
      }
    }
    return false;
  }

  /** The variables Hop was started with, with the project's and environment's on top. */
  private IVariables variables() {
    if (commandVariables == null) {
      commandVariables = Variables.getADefaultVariableSpace();
    }
    return commandVariables;
  }

  /**
   * Keep the enabled project's variables and metadata only where they belong: when -j or -e asked
   * for it, or when what is linted lies inside it.
   *
   * <p>A stock hop-config.json has a default project. Applied to everything, it made {@code hop
   * lint /path/to/other-project} and the pre-commit hook read the default project's connections
   * instead of the other project's own {@code metadata/} folder, and report connections that exist
   * as missing. A default project that does not contain the target is dropped, and the target's own
   * metadata folder is used as before.
   */
  private void applyProjectTo(String path) {
    if (!projectEnabled) {
      return;
    }
    String projectHome = variables().getVariable(CONST_PROJECT_HOME);
    boolean contains =
        !Utils.isEmpty(projectHome)
            && !Utils.isEmpty(path)
            && LintPathUtils.isWithin(new File(path), new File(projectHome));
    if (contains) {
      return;
    }
    if (projectChosen) {
      System.err.println(
          "Warning: "
              + path
              + " is outside the project in use ("
              + projectHome
              + "); its variables and metadata apply.");
      return;
    }
    commandVariables = variablesBeforeProject;
    projectEnabled = false;
    if (verbose) {
      System.out.println(
          "Not using the default project ("
              + projectHome
              + "): it does not contain "
              + path
              + ". Choose a project with -j or -e.");
    }
  }

  /**
   * Bring up Hop far enough to load pipelines and workflows properly.
   *
   * <p>This is not optional bookkeeping. Without it {@code LogChannel.GENERAL} throws "Central Log
   * Store is not initialized" on the first log call, and — worse, because it fails quietly — the
   * transform and action plugin registries are empty, so {@code TransformMeta.getTransform()}
   * returns null and every rule that inspects a transform's or action's own fields silently finds
   * nothing. A lint run that reports "no issues" because the engine never loaded is more damaging
   * than one that crashes.
   */
  private void initializeHopEnvironment() throws HopException {
    quietenHopLogging();
    HopEnvironment.init();

    String projectHome = System.getProperty("HOP_PROJECT_HOME");
    if (!Utils.isEmpty(projectHome) && verbose) {
      System.out.println("Project home: " + projectHome);
    }
  }

  /**
   * {@code --quiet} reports findings only, so Hop's progress logging goes too. Warnings about the
   * configuration, such as a rule id that does not exist, are logged at the minimal level and stay.
   *
   * <p>The general log channel exists before this command runs and read the default level when it
   * was created, so it has to be set on its own; setting the default alone changed nothing.
   */
  private void quietenHopLogging() {
    if (verbose || !quiet) {
      return;
    }
    DefaultLogLevel.setLogLevel(LogLevel.MINIMAL);
    LogChannel.GENERAL.setLogLevel(LogLevel.MINIMAL);
  }

  /**
   * Build a metadata provider over the project's {@code metadata/} folder.
   *
   * <p>Loading a pipeline without one fails outright — Hop needs it to resolve named connections
   * and other referenced metadata — so passing null here meant the CLI could not read a single
   * file. The folder is located by walking up from the lint target, which is how a user thinks
   * about it: point the linter at a pipeline deep in a project and it still finds the project.
   */
  private IHopMetadataProvider resolveMetadataProvider(File target, IVariables variables) {
    // An enabled project brings its own metadata, parent projects included, from wherever its
    // configuration says it lives.
    IHopMetadataProvider projectMetadata = projectEnabled ? metadataProvider : null;
    if (verbose) {
      File metadataFolder = findMetadataFolder(target);
      if (projectMetadata != null) {
        System.out.println(
            "Using the metadata of project home: " + variables.getVariable(CONST_PROJECT_HOME));
      } else if (metadataFolder == null) {
        System.out.println("No metadata/ folder found; linting without a metadata provider.");
      } else {
        System.out.println("Using metadata folder: " + metadataFolder.getAbsolutePath());
      }
    }
    return LintRun.metadataProviderFor(target, variables, projectMetadata);
  }

  private static File findMetadataFolder(File target) {
    return LintRun.findMetadataFolder(target);
  }

  /**
   * The directory the user was in when they ran the command.
   *
   * <p>The {@code hop} launcher runs the JVM from the Hop installation, so {@code user.dir} is the
   * install folder rather than where the command was typed. The launcher passes the real one in
   * {@code hop.origin.dir}; the fallback covers being called any other way.
   */
  private static String userDirectory() {
    String origin = System.getProperty("hop.origin.dir");
    return Utils.isEmpty(origin) ? System.getProperty("user.dir") : origin;
  }

  /**
   * Make the target and every file option relative to where the command was typed.
   *
   * <p>Java resolves a relative path against {@code user.dir}, which under the launcher is the Hop
   * installation: {@code hop lint .} linted the installation, {@code hop lint naming.hpl} was not
   * found, and {@code -o lint.sarif} wrote the report inside the installation.
   */
  void resolvePathOptions() {
    target = resolveAgainstOrigin(target);
    configFile = resolveAgainstOrigin(configFile);
    outputFile = resolveAgainstOrigin(outputFile);
    baselineFile = resolveAgainstOrigin(baselineFile);
    writeBaselineFile = resolveAgainstOrigin(writeBaselineFile);
    stagedFileList = resolveAgainstOrigin(stagedFileList);
  }

  private static String resolveAgainstOrigin(String path) {
    if (Utils.isEmpty(path) || new File(path).isAbsolute()) {
      return path;
    }
    return Paths.get(userDirectory()).resolve(path).normalize().toString();
  }

  private void installGitHook() throws IOException {
    // Resolve from what is being linted, never from the working directory: under the launcher that
    // is the Hop installation, and the hook would land in whatever repository Hop itself sits in.
    File from = new File(Utils.isEmpty(target) ? userDirectory() : target).getAbsoluteFile();
    File gitDir = findGitDirectory(from);
    if (gitDir == null) {
      throw new IOException("No git repository found at or above " + from.getPath() + ".");
    }

    File hooksDir = new File(gitDir, "hooks");
    if (!hooksDir.exists() && !hooksDir.mkdirs()) {
      throw new IOException("Could not create hooks directory: " + hooksDir.getAbsolutePath());
    }

    File hookFile = new File(hooksDir, "pre-commit");
    java.nio.file.Files.writeString(
        hookFile.toPath(), hookScript(), java.nio.charset.StandardCharsets.UTF_8);
    if (!hookFile.setExecutable(true)) {
      throw new IOException("Could not make the pre-commit hook executable: " + hookFile);
    }
    System.out.println("Installed git pre-commit hook: " + hookFile.getAbsolutePath());
  }

  private File findGitDirectory(File start) {
    File current = start;
    while (current != null) {
      File git = new File(current, ".git");
      if (git.exists()) {
        return git;
      }
      current = current.getParentFile();
    }
    return null;
  }

  /**
   * The pre-commit hook this installs.
   *
   * <p>It resolves the launcher at commit time rather than baking in a path, so the hook keeps
   * working when Hop is upgraded or moved, and so the same hook can be committed to a repository
   * that several people clone.
   */
  String hookScript() {
    // git lists staged files relative to the repository root, and the hop launcher changes to the
    // Hop installation before it starts Java, so the paths are made absolute here. Each line pairs
    // a file with a copy of its staged version: the commit holds what is staged, not what is on
    // disk. Renamed files (R) are linted like added ones. A symlink's staged blob is the link's
    // target, and a filtered file's (Git LFS) is a pointer, so those are linted on disk. The traps
    // remove the copies however the script ends, Ctrl-C included; the last command's status is the
    // hook's.
    return """
        #!/bin/sh
        ROOT="$(git rev-parse --show-toplevel)" || exit 1
        STAGED_DIR="$(mktemp -d)" || exit 1
        trap 'rm -rf "$STAGED_DIR"' EXIT
        trap 'exit 1' HUP INT TERM
        STAGED_LIST="$STAGED_DIR/staged-files"
        git -c core.quotePath=false diff --cached --name-only --diff-filter=ACMR | {
          N=0
          while IFS= read -r FILE; do
            case "$FILE" in
              *.hpl|*.hwf|metadata/*.json|*/metadata/*.json)
                MODE="$(git ls-files -s -- "$FILE" | head -n 1 | cut -d ' ' -f 1)"
                case "$MODE:$(git check-attr filter -- "$FILE")" in
                  120000:*) printf '%s/%s\\n' "$ROOT" "$FILE" ;;
                  *": filter: unspecified"|*": filter: unset")
                    N=$((N + 1))
                    git show ":$FILE" > "$STAGED_DIR/$N" || exit 1
                    printf '%s/%s\\t%s/%s\\n' "$ROOT" "$FILE" "$STAGED_DIR" "$N" ;;
                  *) printf '%s/%s\\n' "$ROOT" "$FILE" ;;
                esac ;;
            esac
          done
        } > "$STAGED_LIST" || exit 1
        if [ ! -s "$STAGED_LIST" ]; then
          exit 0
        fi
        HOP="${HOP_HOME:-}/hop"
        if [ ! -x "$HOP" ]; then
          HOP="$(command -v hop || true)"
        fi
        if [ -z "$HOP" ] || [ ! -x "$HOP" ]; then
          echo "The hop launcher was not found. Set HOP_HOME, or put hop on the PATH." >&2
          exit 1
        fi
        "$HOP" lint --pre-commit --staged-file "$STAGED_LIST" \\
          ${HOP_LINT_FAIL_ON:+--fail-on "$HOP_LINT_FAIL_ON"}
        """;
  }

  /**
   * @param hidden how many findings {@code --severity} left out, so an empty text report does not
   *     claim there were none
   */
  private void outputResults(List<LintResult> results, int hidden) {
    String report;
    try {
      if (format == LintReportFormat.TEXT && results.isEmpty() && hidden > 0) {
        report = "No findings at " + severityFilter + " or above.\n";
      } else if (format == LintReportFormat.TEXT) {
        report = LintReportWriter.renderText(results, !quiet);
      } else {
        report =
            LintReportWriter.render(
                format, results, LintRun.toolVersion(), reportBaseDirectory(), invocation);
      }
    } catch (Exception e) {
      System.err.println("Error rendering the " + format.getId() + " report: " + e.getMessage());
      report = LintReportWriter.renderText(results, !quiet);
    }

    if (outputFile != null) {
      try {
        Files.writeString(Paths.get(outputFile), report, StandardCharsets.UTF_8);
        if (!quiet) {
          System.out.println(
              "Wrote "
                  + results.size()
                  + " finding(s) to "
                  + outputFile
                  + " ("
                  + format.getId()
                  + ").");
        }
        return;
      } catch (IOException e) {
        // Falling through to stdout keeps the findings visible rather than losing them
        // because a path was wrong.
        System.err.println("Error writing results to " + outputFile + ": " + e.getMessage());
      }
    }

    // In quiet mode a clean text run says nothing at all; machine formats always print, because
    // a consumer expects a parseable document even when there is nothing to report.
    if (quiet && results.isEmpty() && format == LintReportFormat.TEXT) {
      return;
    }
    System.out.print(report);
  }

  /** Findings are reported relative to the lint target, so CI paths match the repository. */
  private Path reportBaseDirectory() {
    return Utils.isEmpty(target) ? null : LintRun.baseDirectoryOf(new File(target));
  }
}
