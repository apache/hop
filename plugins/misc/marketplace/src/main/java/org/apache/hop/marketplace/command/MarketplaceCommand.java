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

package org.apache.hop.marketplace.command;

import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.marketplace.catalog.OptionalPluginCatalog;
import org.apache.hop.marketplace.catalog.OptionalPluginInfo;
import org.apache.hop.marketplace.catalog.PluginDiscovery;
import org.apache.hop.marketplace.catalog.PluginUpdates;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.apache.hop.marketplace.config.MarketplaceRepository;
import org.apache.hop.marketplace.config.MarketplaceRepositoryDefinition;
import org.apache.hop.marketplace.env.EnvironmentApplier;
import org.apache.hop.marketplace.env.EnvironmentDrift;
import org.apache.hop.marketplace.env.InstallSpecSource;
import org.apache.hop.marketplace.install.HopHome;
import org.apache.hop.marketplace.install.InstallReceipt;
import org.apache.hop.marketplace.install.PendingChanges;
import org.apache.hop.marketplace.install.PluginInstallConstraints;
import org.apache.hop.marketplace.install.PluginInstaller;
import org.apache.hop.marketplace.install.PluginUninstaller;
import org.apache.hop.marketplace.install.PluginVerifier;
import org.apache.hop.marketplace.resolve.MavenCoordinates;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

@Getter
@Setter
@Command(
    name = "marketplace",
    mixinStandardHelpOptions = true,
    description = "Install and manage optional Hop plugins from a Maven repository",
    subcommands = {
      MarketplaceCommand.InstallCommand.class,
      MarketplaceCommand.UninstallCommand.class,
      MarketplaceCommand.UpdateCommand.class,
      MarketplaceCommand.RollbackCommand.class,
      MarketplaceCommand.VerifyCommand.class,
      MarketplaceCommand.ReinstallCommand.class,
      MarketplaceCommand.ListCommand.class,
      MarketplaceCommand.QueryCommand.class,
      MarketplaceCommand.ApplyCommand.class,
      MarketplaceCommand.ValidateCommand.class,
      MarketplaceCommand.RepoCommand.class
    })
@HopCommand(id = "marketplace", description = "Hop plugin marketplace")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class MarketplaceCommand implements Runnable, IHopCommand, IHasHopMetadataProvider {
  private static final String CONST_ERROR = "ERROR: ";

  /**
   * Id of the {@code --repo-url} repository unless {@code --repo-id} or {@code HOP_PLUGINS_REPO_ID}
   * names another. The Docker image uses it for {@code HOP_PLUGINS_MAVEN_REPO}.
   */
  public static final String DEFAULT_AD_HOC_REPOSITORY_ID = "corporate-repo";

  private ILogChannel log;
  private CommandLine cmd;
  private IVariables variables;
  private MultiMetadataProvider metadataProvider;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.log = new LogChannel("Marketplace");
    // Wire nested subcommands (including marketplace repo *) with shared context
    wireSubcommands(cmd, log, variables);
  }

  /**
   * For a plugin discovery did not find: it is not known to be up to date. Repositories with
   * browse=false are not searched, and one that does not answer finds nothing.
   */
  static String notFoundMessage(InstallReceipt receipt) {
    return receipt.getArtifactId()
        + " ("
        + receipt.getVersion()
        + ") was not found in any browsable repository, so it may not be up to date."
        + " Repositories with browse=false are not searched"
        + (StringUtils.isBlank(receipt.getRepositoryId())
            ? "."
            : "; it was installed from '" + receipt.getRepositoryId() + "'.");
  }

  /** The plugins that changed along because they share files with the one asked for, if any. */
  static void printInstalledTogether(InstallReceipt receipt) {
    for (MavenCoordinates other : receipt.getInstalledTogether()) {
      System.out.println(
          other.artifactId()
              + " is now at version "
              + other.version()
              + " too: it shares files with "
              + receipt.getArtifactId()
              + ".");
    }
  }

  /** The file changes left for the next Hop start because the files were in use, if any. */
  static void printPendingChanges(Path hopHome, ILogChannel log) {
    try {
      List<String> pending = new PendingChanges(hopHome).describe();
      if (pending.isEmpty()) {
        return;
      }
      System.out.println("Some files are in use. Hop makes these changes the next time it starts:");
      for (String line : pending) {
        System.out.println("  " + line);
      }
    } catch (HopException e) {
      if (log != null) {
        log.logError("Unable to read the pending marketplace changes", e);
      }
    }
  }

  private static void wireSubcommands(
      CommandLine commandLine, ILogChannel log, IVariables variables) {
    for (CommandLine sub : commandLine.getSubcommands().values()) {
      Object userObject = sub.getCommand();
      if (userObject instanceof MarketplaceSubCommand nested) {
        nested.init(log, variables);
      }
      wireSubcommands(sub, log, variables);
    }
  }

  @Override
  public void run() {
    cmd.usage(System.out);
  }

  public static String resolveDefaultVersion(MarketplaceConfig config) {
    if (StringUtils.isNotBlank(config.getDefaultVersion())) {
      return config.getDefaultVersion();
    }
    String[] versions = new HopVersionProvider().getVersion();
    if (versions != null && versions.length > 0 && StringUtils.isNotBlank(versions[0])) {
      return versions[0];
    }
    // Development builds often have null Implementation-Version
    return System.getProperty("hop.version", "2.19.0-SNAPSHOT");
  }

  abstract static class MarketplaceSubCommand implements Runnable {
    protected ILogChannel log;
    protected IVariables variables;

    void init(ILogChannel log, IVariables variables) {
      this.log = log;
      this.variables = variables;
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "install",
      description =
          "Download and install one or more plugin zips. Short names resolve via the same discovery"
              + " as query (e.g. datavault → hop-datavault:0.4.0-SNAPSHOT from a browse repo)."
              + " Every coordinate is resolved before the first download, so a typo fails before"
              + " anything is fetched. A plugin that fails to install does not stop the others;"
              + " the command exits non-zero when any of them failed.")
  public static class InstallCommand extends MarketplaceSubCommand {
    @Parameters(
        index = "0",
        arity = "1..*",
        paramLabel = "COORDINATE",
        description =
            "One or more short names, artifactIds, artifactId:version, or"
                + " groupId:artifactId:version, separated by spaces"
                + " (e.g. datavault hop-tech-parquet hop-datavault:0.4.0-SNAPSHOT)")
    private List<String> coordinates;

    @Option(
        names = {"--repo"},
        description =
            "Use only this repository id (skip fallback chain) or base URL. Default: prefer discovery"
                + " source, then primary and other enabled repos.")
    private String repoId;

    @Option(
        names = {"--repo-url"},
        description =
            "Maven repository base URL to try first (corporate Artifactory, Nexus, or a plain"
                + " Maven repository). Other configured repositories are still used when the"
                + " plugin is not there. Pass --repo <id> (not a URL) to use only one repository.")
    private String repoUrl;

    @Option(
        names = {"--repo-id"},
        description =
            "Repository id created for --repo-url. Defaults to the HOP_PLUGINS_REPO_ID"
                + " environment variable, or corporate-repo. Credentials are read from"
                + " HOP_MARKETPLACE_<ID>_USERNAME, HOP_MARKETPLACE_<ID>_PASSWORD and"
                + " HOP_MARKETPLACE_<ID>_TOKEN.")
    private String adHocRepoId;

    @Option(
        names = {"--username"},
        description = "Optional Basic auth username for the repository specified in --repo-url")
    private String username;

    @Option(
        names = {"--password"},
        description =
            "Optional Basic auth password or bearer token for the repository specified in"
                + " --repo-url. Prefer HOP_MARKETPLACE_<ID>_PASSWORD or _TOKEN so the secret is"
                + " not on the process command line.")
    private String password;

    @Option(
        names = {"--auth-type"},
        description = "Authentication type for --repo-url: auto (default), none, basic or token")
    private String authType;

    @Option(
        names = {"--repo-type"},
        description =
            "Browse API for --repo-url: auto (default), nexus, forgejo, jfrog, or maven. maven is"
                + " a plain repository that cannot be browsed; pass groupId:artifactId:version.")
    private String repoType;

    @Override
    public void run() {
      try {
        if (log == null) {
          log = new LogChannel("Marketplace");
        }
        MarketplaceConfig config = MarketplaceConfig.load();
        if (!config.isEnabled()) {
          throw new HopException("Marketplace is disabled in hop-config.json");
        }

        // If repoId is an HTTP/HTTPS URL and repoUrl was omitted, treat it as repoUrl
        if (StringUtils.isBlank(repoUrl)
            && StringUtils.isNotBlank(repoId)
            && (repoId.startsWith("http://") || repoId.startsWith("https://"))) {
          repoUrl = repoId;
          repoId = null;
        }

        MarketplaceRepository adHoc = registerAdHocRepository(config);
        // --repo <id> stays exclusive. --repo-url is preferred and still falls back, including
        // when --repo was only the URL we just turned into the ad-hoc repository.
        String forceRepoId = null;
        if (StringUtils.isNotBlank(repoId) && (adHoc == null || !repoId.equals(adHoc.getId()))) {
          forceRepoId = repoId;
        }

        Path hopHome = HopHome.resolve();
        PluginInstaller installer = new PluginInstaller(log, hopHome, config);

        // Resolve the whole list before fetching anything: an unknown or ambiguous coordinate at
        // the end of the line should not surface after three plugins have already downloaded.
        List<PluginDiscovery.InstallTarget> targets = new ArrayList<>();
        for (String coordinate : coordinates) {
          PluginDiscovery.InstallTarget target =
              PluginDiscovery.resolveInstall(
                  coordinate, config.getGroupId(), resolveDefaultVersion(config), config, log);
          if (adHoc != null && forceRepoId == null) {
            rejectUnresolvedShortName(coordinate, target, adHoc);
          }
          printResolution(coordinate, target);
          targets.add(target);
        }

        // Exclusive-group preflight on the whole selection before the first download: installing
        // two variants of the same group (for example the OpenTelemetry light and full variants) or
        // a variant that conflicts with an already installed plugin is rejected up front.
        List<OptionalPluginInfo> candidates = new ArrayList<>();
        for (PluginDiscovery.InstallTarget target : targets) {
          MavenCoordinates coordinates = target.coordinates();
          candidates.add(
              OptionalPluginCatalog.lookup(coordinates.groupId(), coordinates.artifactId()));
        }
        final var installedVariants =
            PluginInstallConstraints.readInstalledVariants(hopHome, config.getGroupId(), log);
        HopException conflicts =
            PluginInstallConstraints.batchConflictError(
                PluginInstallConstraints.batchConflicts(candidates, installedVariants),
                "install the selected plugin(s)");
        if (conflicts != null) {
          throw conflicts;
        }
        installer.activateAllPending();
        installer.setRequestedVersions(
            targets.stream().map(PluginDiscovery.InstallTarget::coordinates).toList());

        List<String> failed = new ArrayList<>();
        int installed = 0;
        ConsoleInstallListener progress = ConsoleInstallListener.forStdOut();
        try {
          for (int i = 0; i < targets.size(); i++) {
            PluginDiscovery.InstallTarget target = targets.get(i);
            MavenCoordinates gav = target.coordinates();
            // Prints "[2/5] hop-tech-parquet"; silent for a single install.
            progress.item(gav.artifactId(), i, targets.size());
            try {
              String preferred = target.preferredRepoId();
              if (adHoc != null && forceRepoId == null) {
                preferred = adHoc.getId();
              }
              InstallReceipt receipt =
                  installer.install(gav, true, forceRepoId, preferred, progress, candidates.get(i));
              installed++;
              System.out.println(installedMessage(gav, receipt, hopHome, targets.size() == 1));
              printInstalledTogether(receipt);
            } catch (Exception e) {
              // One plugin failing shouldn't cost the user the rest of the batch. Everything that
              // went wrong is listed at the end, and the exit code still reports failure.
              // Close any half-drawn progress bar so the error starts on its own row.
              progress.complete();
              failed.add(gav.artifactId());
              System.err.println("ERROR: failed to install " + gav.gav() + ": " + e.getMessage());
              if (log != null) {
                log.logError("Marketplace install failed for " + gav.gav(), e);
              }
            }
          }
        } finally {
          // Close off the in-place bar line so what follows starts on a fresh row.
          progress.complete();
        }

        if (targets.size() > 1) {
          System.out.println(
              installed
                  + " of "
                  + targets.size()
                  + " plugins installed under "
                  + hopHome
                  + ". Restart Hop to load them.");
        }
        printPendingChanges(hopHome, log);
        if (!failed.isEmpty()) {
          throw new CommandLine.ExecutionException(
              new CommandLine(this), "failed to install: " + String.join(", ", failed));
        }
      } catch (CommandLine.ExecutionException e) {
        throw e;
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        if (log != null) {
          log.logError("Marketplace install failed", e);
        }
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "install failed" : e.getMessage(), e);
      }
    }

    /** Report what a short name resolved to, unless the user already typed the full coordinate. */
    private void printResolution(String coordinate, PluginDiscovery.InstallTarget target) {
      MavenCoordinates gav = target.coordinates();
      if (StringUtils.isNotBlank(target.preferredRepoId()) && StringUtils.isBlank(repoId)) {
        System.out.println(
            "Resolved "
                + coordinate
                + " → "
                + gav.gav()
                + " (prefer repo '"
                + target.preferredRepoId()
                + "')");
      } else if (!coordinate.trim().equals(gav.artifactId()) || !coordinate.contains(":")) {
        System.out.println("Resolved " + coordinate + " → " + gav.gav());
      }
    }

    private static String installedMessage(
        MavenCoordinates gav, InstallReceipt receipt, Path hopHome, boolean single) {
      if (receipt.isAlreadyPresent()) {
        return "Plugin " + gav.gav() + " is already installed under " + hopHome + ".";
      }
      return "Plugin "
          + gav.gav()
          + " installed under "
          + hopHome
          + (receipt.getRepositoryId() != null
              ? " from repo '" + receipt.getRepositoryId() + "'"
              : "")
          // For a batch the restart hint belongs on the summary line, not on every plugin.
          + (single ? ". Restart Hop to load it." : ".");
    }

    /**
     * Default id is {@code corporate-repo}, matching {@code HOP_PLUGINS_REPO_ID}. An id that is
     * already configured is reused so credential variable names stay stable across starts.
     */
    private MarketplaceRepository registerAdHocRepository(MarketplaceConfig config) {
      if (StringUtils.isBlank(repoUrl)) {
        return null;
      }
      String id = resolveAdHocRepoId();
      MarketplaceRepository adHoc = config.findRepository(id);
      if (adHoc == null) {
        adHoc = new MarketplaceRepository(id, "Ad-hoc Repository", repoUrl, false);
        if (config.getRepositories() == null) {
          config.setRepositories(new ArrayList<>());
        }
        config.getRepositories().add(0, adHoc);
      } else {
        adHoc.setUrl(repoUrl);
        adHoc.setEnabled(true);
      }
      if (StringUtils.isNotBlank(username)) {
        adHoc.setUsername(username);
      }
      if (StringUtils.isNotBlank(password)) {
        adHoc.setPassword(password);
      }
      if (StringUtils.isNotBlank(authType)) {
        adHoc.setAuthType(authType);
      }
      applyRepoType(adHoc, repoType);
      return adHoc;
    }

    private String resolveAdHocRepoId() {
      if (StringUtils.isNotBlank(adHocRepoId)) {
        return adHocRepoId.trim();
      }
      String fromEnv = System.getenv("HOP_PLUGINS_REPO_ID");
      if (StringUtils.isNotBlank(fromEnv)) {
        return fromEnv.trim();
      }
      return DEFAULT_AD_HOC_REPOSITORY_ID;
    }

    static void applyRepoType(MarketplaceRepository repo, String repoType) {
      String type = StringUtils.trimToEmpty(repoType);
      if (type.isEmpty() || MarketplaceRepository.BROWSER_AUTO.equalsIgnoreCase(type)) {
        repo.setBrowserType(MarketplaceRepository.BROWSER_AUTO);
        repo.setBrowse(repo.supportsBrowseApi());
        return;
      }
      if ("maven".equalsIgnoreCase(type) || "none".equalsIgnoreCase(type)) {
        repo.setBrowserType(MarketplaceRepository.BROWSER_AUTO);
        repo.setBrowse(false);
        return;
      }
      repo.setBrowserType(type.toLowerCase(Locale.ROOT));
      repo.setBrowse(true);
    }

    /**
     * A short name against a repository that cannot be browsed must not be rewritten to {@code
     * org.apache.hop:artifact:version}. A full {@code groupId:artifactId:version} is unchanged, and
     * a name that discovery already resolved (the Apache catalog, for example) is kept.
     */
    static void rejectUnresolvedShortName(
        String coordinate, PluginDiscovery.InstallTarget target, MarketplaceRepository adHoc)
        throws HopException {
      if (adHoc == null || target == null || target.discovered() || adHoc.canBrowse()) {
        return;
      }
      String trimmed = coordinate == null ? "" : coordinate.trim();
      if (trimmed.split(":", -1).length >= 3) {
        return;
      }
      throw new HopException(
          "Repository '"
              + adHoc.getId()
              + "' cannot be browsed, so '"
              + coordinate
              + "' cannot be resolved. Pass groupId:artifactId:version.");
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "uninstall",
      description = "Remove a plugin previously installed via the marketplace")
  static class UninstallCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ARTIFACT_ID", description = "e.g. hop-tech-parquet")
    private String artifactId;

    @Override
    public void run() {
      try {
        Path hopHome = HopHome.resolve();
        new PluginUninstaller(log, hopHome).uninstall(artifactId);
        System.out.println("Uninstalled " + artifactId + ". Restart Hop.");
        printPendingChanges(hopHome, log);
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "uninstall failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "update",
      description =
          "Install the newest version of plugins installed via the marketplace. Discovery finds"
              + " the newest version, as for query. The version installed now is kept, so"
              + " 'rollback' can put it back. A plugin that fails to update does not stop the"
              + " others; the command exits non-zero when any of them failed.")
  public static class UpdateCommand extends MarketplaceSubCommand {
    @Parameters(
        index = "0",
        arity = "0..*",
        paramLabel = "ARTIFACT_ID",
        description = "Plugins to update, e.g. hop-tech-parquet")
    private List<String> artifactIds;

    @Option(
        names = {"--all"},
        description = "Update every plugin installed via the marketplace that has a newer version")
    private boolean all;

    @Override
    public void run() {
      boolean named = artifactIds != null && !artifactIds.isEmpty();
      if (all == named) {
        throw new CommandLine.ParameterException(
            new CommandLine(this), "Pass one or more artifact ids, or --all");
      }
      try {
        if (log == null) {
          log = new LogChannel("Marketplace");
        }
        MarketplaceConfig config = MarketplaceConfig.load();
        if (!config.isEnabled()) {
          throw new HopException("Marketplace is disabled in hop-config.json");
        }
        Path hopHome = HopHome.resolve();
        PluginInstaller installer = new PluginInstaller(log, hopHome, config);

        // Check the requested selection before activation, then retain version discovery from
        // the newly activated receipts, including plugins that were only staged at entry.
        final var requestedUpdates = new ArrayList<OptionalPluginInfo>();
        for (final var receipt : PluginInstaller.readAllReceipts(hopHome, log)) {
          if (!receipt.isUninstallPending()
              && (all || artifactIds.contains(receipt.getArtifactId()))) {
            requestedUpdates.add(
                OptionalPluginCatalog.lookup(
                    StringUtils.defaultIfBlank(receipt.getGroupId(), config.getGroupId()),
                    receipt.getArtifactId()));
          }
        }
        final var requestedConflicts =
            PluginInstallConstraints.batchConflictError(
                PluginInstallConstraints.batchConflicts(
                    requestedUpdates,
                    PluginInstallConstraints.readInstalledVariants(
                        hopHome, config.getGroupId(), log)),
                "update the selected plugin(s)");
        if (requestedConflicts != null) {
          throw requestedConflicts;
        }
        installer.activateAllPending();

        List<String> failed = new ArrayList<>();
        List<InstallReceipt> receipts = new ArrayList<>();
        List<OptionalPluginInfo> discovered = new ArrayList<>();
        if (all) {
          for (InstallReceipt receipt : PluginInstaller.readAllReceipts(hopHome, log)) {
            if (!receipt.isPendingActivation() && !receipt.isUninstallPending()) {
              receipts.add(receipt);
            }
          }
          if (receipts.isEmpty()) {
            System.out.println("No marketplace-installed plugins.");
            return;
          }
          discovered.addAll(PluginDiscovery.query(null, null, config, log));
        } else {
          for (String artifactId : artifactIds) {
            InstallReceipt receipt = PluginInstaller.readReceipt(hopHome, artifactId);
            if (receipt == null || receipt.isUninstallPending()) {
              System.err.println(
                  CONST_ERROR
                      + artifactId
                      + " is not installed via the marketplace. Use 'install' instead.");
              failed.add(artifactId);
            } else if (receipt.isPendingActivation()) {
              System.err.println(
                  CONST_ERROR + artifactId + " is staged and not active yet. Restart Hop first.");
              failed.add(artifactId);
            } else {
              receipts.add(receipt);
              discovered.addAll(PluginDiscovery.query(artifactId, null, config, log));
            }
          }
        }

        List<PluginUpdates.Update> updates = PluginUpdates.outdated(receipts, discovered);
        Set<String> outdated = new HashSet<>();
        for (PluginUpdates.Update update : updates) {
          outdated.add(update.receipt().getArtifactId());
        }
        // Check the whole update selection against installed and pending variants before downloads.
        List<OptionalPluginInfo> updateCandidates = new ArrayList<>();
        for (PluginUpdates.Update update : updates) {
          MavenCoordinates coords = PluginUpdates.coordinates(update, config);
          updateCandidates.add(OptionalPluginCatalog.lookup(coords.groupId(), coords.artifactId()));
        }
        HopException updateConflicts =
            PluginInstallConstraints.batchConflictError(
                PluginInstallConstraints.batchConflicts(
                    updateCandidates,
                    PluginInstallConstraints.readInstalledVariants(
                        hopHome, config.getGroupId(), log)),
                "update the selected plugin(s)");
        if (updateConflicts != null) {
          throw updateConflicts;
        }
        for (InstallReceipt receipt : receipts) {
          if (outdated.contains(receipt.getArtifactId())) {
            continue;
          }
          if (PluginUpdates.isDiscovered(receipt, discovered)) {
            System.out.println(
                receipt.getArtifactId() + " is up to date (" + receipt.getVersion() + ").");
          } else {
            System.out.println(notFoundMessage(receipt));
          }
        }

        List<MavenCoordinates> requested = new ArrayList<>();
        for (PluginUpdates.Update update : updates) {
          requested.add(PluginUpdates.coordinates(update, config));
        }
        installer.setRequestedVersions(requested);

        int updated = 0;
        ConsoleInstallListener progress = ConsoleInstallListener.forStdOut();
        try {
          for (int i = 0; i < updates.size(); i++) {
            PluginUpdates.Update update = updates.get(i);
            InstallReceipt receipt = update.receipt();
            MavenCoordinates gav = PluginUpdates.coordinates(update, config);
            progress.item(gav.artifactId(), i, updates.size());
            try {
              InstallReceipt after =
                  installer.install(
                      gav, true, null, PluginUpdates.preferredRepository(update, config), progress);
              progress.complete();
              updated++;
              System.out.println(
                  "Updated "
                      + gav.artifactId()
                      + " from "
                      + receipt.getVersion()
                      + " to "
                      + gav.version()
                      + ". 'hop marketplace rollback "
                      + gav.artifactId()
                      + "' puts "
                      + receipt.getVersion()
                      + " back.");
              printInstalledTogether(after);
            } catch (Exception e) {
              progress.complete();
              failed.add(gav.artifactId());
              System.err.println("ERROR: failed to update " + gav.gav() + ": " + e.getMessage());
              log.logError("Marketplace update failed for " + gav.gav(), e);
            }
          }
        } finally {
          progress.complete();
        }
        if (updated > 0) {
          System.out.println("Restart Hop to load the new versions.");
        }
        printPendingChanges(hopHome, log);
        if (!failed.isEmpty()) {
          throw new CommandLine.ExecutionException(
              new CommandLine(this), "failed to update: " + String.join(", ", failed));
        }
      } catch (CommandLine.ExecutionException e) {
        throw e;
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        if (log != null) {
          log.logError("Marketplace update failed", e);
        }
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "update failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "rollback",
      description =
          "Put back the version of a plugin that the installed version replaced. The marketplace"
              + " keeps that version when it installs another one. Run rollback again to return"
              + " to the newer version.")
  public static class RollbackCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ARTIFACT_ID", description = "e.g. hop-tech-parquet")
    private String artifactId;

    @Override
    public void run() {
      try {
        if (log == null) {
          log = new LogChannel("Marketplace");
        }
        Path hopHome = HopHome.resolve();
        PluginInstaller installer = new PluginInstaller(log, hopHome, MarketplaceConfig.load());
        installer.activateAllPending();
        InstallReceipt before = PluginInstaller.readReceipt(hopHome, artifactId);
        ConsoleInstallListener progress = ConsoleInstallListener.forStdOut();
        InstallReceipt after;
        try {
          after = installer.rollback(artifactId, progress);
        } finally {
          progress.complete();
        }
        System.out.println(
            "Rolled back "
                + artifactId
                + " from "
                + (before == null ? "?" : before.getVersion())
                + " to "
                + after.getVersion()
                + ". Restart Hop.");
        printInstalledTogether(after);
        printPendingChanges(hopHome, log);
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "rollback failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "verify",
      description =
          "Compare the files of plugins installed via the marketplace with their install receipts:"
              + " list the files that are missing or no longer have the content the install wrote."
              + " Changes nothing. Exit code 1 when files are missing or modified.")
  public static class VerifyCommand extends MarketplaceSubCommand {
    @Parameters(
        index = "0",
        arity = "0..*",
        paramLabel = "ARTIFACT_ID",
        description = "Plugins to verify, e.g. hop-tech-parquet. Default: every one.")
    private List<String> artifactIds;

    @Override
    public void run() {
      try {
        if (log == null) {
          log = new LogChannel("Marketplace");
        }
        Path hopHome = HopHome.resolve();
        PluginVerifier verifier = new PluginVerifier(log, hopHome);
        List<PluginVerifier.Result> results = new ArrayList<>();
        if (artifactIds == null || artifactIds.isEmpty()) {
          results.addAll(verifier.verifyAll());
          if (results.isEmpty()) {
            System.out.println("No marketplace-installed plugins.");
            return;
          }
        }
        // Not installed via the marketplace, unreadable, or missing or modified files
        List<String> failed = new ArrayList<>();
        if (artifactIds != null) {
          for (String artifactId : artifactIds) {
            try {
              results.add(verifier.verify(artifactId));
            } catch (HopException e) {
              System.err.println(CONST_ERROR + StringUtils.strip(e.getMessage()));
              failed.add(artifactId);
            }
          }
        }
        for (PluginVerifier.Result result : results) {
          for (String line : describe(result)) {
            System.out.println(line);
          }
          if (result.isDamaged() || result.state() == PluginVerifier.State.UNREADABLE) {
            failed.add(result.artifactId());
          }
        }
        if (failed.isEmpty()) {
          return;
        }
        List<String> reinstallable =
            results.stream()
                .filter(PluginVerifier.Result::isDamaged)
                .map(PluginVerifier.Result::artifactId)
                .toList();
        if (!reinstallable.isEmpty()) {
          System.out.println(
              reinstallable.size()
                  + " plugin(s) have missing or modified files. 'hop marketplace reinstall "
                  + String.join(" ", reinstallable)
                  + "' installs them again.");
        }
        throw new CommandLine.ExecutionException(
            new CommandLine(this), "verify failed for: " + String.join(", ", failed));
      } catch (CommandLine.ExecutionException e) {
        throw e;
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "verify failed" : e.getMessage(), e);
      }
    }

    /** The lines for one plugin: its state, then one indented line per file found. */
    static List<String> describe(PluginVerifier.Result result) {
      List<String> lines = new ArrayList<>();
      String name =
          result.artifactId()
              + (StringUtils.isBlank(result.version()) ? "" : " " + result.version());
      lines.add(
          switch (result.state()) {
            case OK ->
                name
                    + ": OK"
                    + (result.withoutChecksums()
                        ? " (all files are there; the receipt has no checksums, so their content"
                            + " was not checked. A reinstall records them.)"
                        : "");
            case DAMAGED -> name + ": missing or modified files";
            case UNREADABLE -> name + ": " + result.error();
            case PENDING_ACTIVATION ->
                name + ": not checked, Hop activates this version the next time it starts";
            case UNINSTALL_PENDING ->
                name
                    + ": uninstall not finished; the next install, apply or uninstall removes the"
                    + " rest";
          });
      for (PluginVerifier.FileFinding file : result.files()) {
        lines.add("  " + findingLabel(file) + "  " + file.path());
      }
      return lines;
    }

    private static String findingLabel(PluginVerifier.FileFinding file) {
      return switch (file.finding()) {
        case MISSING -> "missing";
        case MODIFIED -> "modified" + (file.detail() == null ? "" : " (" + file.detail() + ")");
        case SHARED_BY_OTHER -> "ok, written by " + file.detail() + ":";
        case SHARED_KEPT -> "ok, kept the copy that was there:";
        case OBSOLETE -> "old version, removed later:";
        case UNKNOWN -> "not installed by the marketplace:";
      };
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "reinstall",
      description =
          "Download and install the installed version of plugins again, also when all their files"
              + " are there, to replace files that are missing or modified. The repository a"
              + " plugin was installed from is tried first. A plugin that fails to reinstall does"
              + " not stop the others; the command exits non-zero when any of them failed.")
  public static class ReinstallCommand extends MarketplaceSubCommand {
    @Parameters(
        index = "0",
        arity = "1..*",
        paramLabel = "ARTIFACT_ID",
        description = "Plugins to reinstall, e.g. hop-tech-parquet")
    private List<String> artifactIds;

    @Override
    public void run() {
      try {
        if (log == null) {
          log = new LogChannel("Marketplace");
        }
        MarketplaceConfig config = MarketplaceConfig.load();
        if (!config.isEnabled()) {
          throw new HopException("Marketplace is disabled in hop-config.json");
        }
        Path hopHome = HopHome.resolve();
        PluginInstaller installer = new PluginInstaller(log, hopHome, config);
        installer.activateAllPending();
        List<String> failed = new ArrayList<>();
        int reinstalled = 0;
        ConsoleInstallListener progress = ConsoleInstallListener.forStdOut();
        try {
          for (int i = 0; i < artifactIds.size(); i++) {
            String artifactId = artifactIds.get(i);
            progress.item(artifactId, i, artifactIds.size());
            try {
              InstallReceipt receipt = installer.reinstall(artifactId, progress);
              progress.complete();
              reinstalled++;
              System.out.println("Reinstalled " + artifactId + " " + receipt.getVersion() + ".");
              printInstalledTogether(receipt);
            } catch (Exception e) {
              progress.complete();
              failed.add(artifactId);
              System.err.println(
                  CONST_ERROR
                      + "failed to reinstall "
                      + artifactId
                      + ": "
                      + StringUtils.strip(e.getMessage()));
              log.logError("Marketplace reinstall failed for " + artifactId, e);
            }
          }
        } finally {
          progress.complete();
        }
        if (reinstalled > 0) {
          System.out.println("Restart Hop to load the reinstalled plugins.");
        }
        printPendingChanges(hopHome, log);
        if (!failed.isEmpty()) {
          throw new CommandLine.ExecutionException(
              new CommandLine(this), "failed to reinstall: " + String.join(", ", failed));
        }
      } catch (CommandLine.ExecutionException e) {
        throw e;
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        if (log != null) {
          log.logError("Marketplace reinstall failed", e);
        }
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "reinstall failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "list",
      description = "List marketplace-installed plugins (receipts)")
  public static class ListCommand extends MarketplaceSubCommand {
    @Option(
        names = {"--outdated"},
        description =
            "Only list the plugins that have a newer version, and that version. Runs discovery,"
                + " as query does.")
    private boolean outdated;

    @Override
    public void run() {
      try {
        Path hopHome = HopHome.resolve();
        if (outdated) {
          listOutdated(hopHome);
          return;
        }
        Path receipts = hopHome.resolve(PluginInstaller.RECEIPTS_DIR);
        if (!Files.isDirectory(receipts)) {
          System.out.println("No marketplace-installed plugins.");
          return;
        }
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(receipts, "*.json")) {
          boolean any = false;
          for (Path file : stream) {
            any = true;
            InstallReceipt receipt =
                HopJson.newMapper().readValue(file.toFile(), InstallReceipt.class);
            System.out.printf(
                "%s  %s:%s:%s%s%n",
                receipt.getArtifactId(),
                receipt.getGroupId(),
                receipt.getArtifactId(),
                receipt.getVersion(),
                receipt.isUninstallPending()
                    ? " (uninstall pending)"
                    : receipt.isPendingActivation() ? " (pending activation)" : "");
          }
          if (!any) {
            System.out.println("No marketplace-installed plugins.");
          }
        }
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "list failed" : e.getMessage(), e);
      }
    }

    private void listOutdated(Path hopHome) throws HopException {
      if (log == null) {
        log = new LogChannel("Marketplace");
      }
      MarketplaceConfig config = MarketplaceConfig.load();
      if (!config.isEnabled()) {
        throw new HopException("Marketplace is disabled in hop-config.json");
      }
      List<InstallReceipt> receipts = new ArrayList<>();
      for (InstallReceipt receipt : PluginInstaller.readAllReceipts(hopHome, log)) {
        if (!receipt.isPendingActivation() && !receipt.isUninstallPending()) {
          receipts.add(receipt);
        }
      }
      if (receipts.isEmpty()) {
        System.out.println("No marketplace-installed plugins.");
        return;
      }
      List<OptionalPluginInfo> discovered = PluginDiscovery.query(null, null, config, log);
      List<PluginUpdates.Update> updates = PluginUpdates.outdated(receipts, discovered);
      List<InstallReceipt> notFound =
          receipts.stream().filter(r -> !PluginUpdates.isDiscovered(r, discovered)).toList();
      for (InstallReceipt receipt : notFound) {
        System.out.println(notFoundMessage(receipt));
      }
      if (updates.isEmpty()) {
        System.out.println(
            notFound.isEmpty()
                ? "All marketplace-installed plugins are up to date."
                : "No newer versions found for the other marketplace-installed plugins.");
        return;
      }
      List<List<String>> rows = new ArrayList<>();
      for (PluginUpdates.Update update : updates) {
        rows.add(
            List.of(
                update.receipt().getArtifactId(),
                Const.NVL(update.receipt().getVersion(), ""),
                update.latest().getVersion(),
                Const.NVL(update.latest().getSource(), "")));
      }
      CliTable.printTable(
          System.out, List.of("ARTIFACT", "INSTALLED", "AVAILABLE", "SOURCE"), rows);
      System.out.println(
          updates.size() + " plugin(s) can be updated with 'hop marketplace update'.");
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "query",
      description =
          "Search plugins: bundled Apache optional catalog plus every enabled repository with"
              + " browse=true (live Nexus zip list). Filter is a case-insensitive substring."
              + " Default output is an ASCII table; use --csv for machine-readable CSV.")
  static class QueryCommand extends MarketplaceSubCommand {
    private static final int TABLE_DESCRIPTION_MAX = 56;

    @Parameters(
        index = "0",
        arity = "0..1",
        paramLabel = "FILTER",
        description =
            "Case-insensitive substring to match. Omit or use empty string to list matches.")
    private String filter;

    @Option(
        names = {"--repo"},
        description =
            "Only include this repository id among browse-enabled remotes (Apache catalog still"
                + " included).")
    private String repoId;

    @Option(
        names = {"--csv"},
        description = "Print results as CSV (header + rows) instead of an ASCII table")
    private boolean csv;

    @Option(
        names = {"--include-gav"},
        description = "Include a GAV (groupId:artifactId:version) column in the output")
    private boolean includeGav;

    @Override
    public void run() {
      try {
        Path hopHome = null;
        try {
          hopHome = HopHome.resolve();
        } catch (Exception ignored) {
          // installed status is optional
        }
        MarketplaceConfig config = MarketplaceConfig.load();
        List<OptionalPluginInfo> matches = PluginDiscovery.query(filter, repoId, config, log);

        List<String> headers = queryHeaders(includeGav);
        List<List<String>> rows = new ArrayList<>();
        for (OptionalPluginInfo info : matches) {
          rows.add(queryRow(info, hopHome, includeGav, csv));
        }

        if (csv) {
          // Always emit header so scripts get stable columns even when empty
          CliTable.printCsv(System.out, headers, rows);
          return;
        }

        if (matches.isEmpty()) {
          System.out.println(
              "No plugins match filter: " + (StringUtils.isBlank(filter) ? "(all)" : filter));
          return;
        }
        CliTable.printTable(System.out, headers, rows);
        System.out.println(matches.size() + " plugin(s) matched.");
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "query failed" : e.getMessage(), e);
      }
    }

    static List<String> queryHeaders(boolean includeGav) {
      List<String> headers = new ArrayList<>();
      headers.add("ARTIFACT");
      headers.add("VERSION");
      headers.add("CATEGORY");
      headers.add("SOURCE");
      if (includeGav) {
        headers.add("GAV");
      }
      headers.add("INSTALLED");
      headers.add("UPDATED");
      headers.add("DESCRIPTION");
      return headers;
    }

    static List<String> queryRow(
        OptionalPluginInfo info, Path hopHome, boolean includeGav, boolean fullDescription) {
      List<String> row = new ArrayList<>();
      row.add(Const.NVL(info.getArtifactId(), ""));
      row.add(Const.NVL(info.getVersion(), ""));
      row.add(Const.NVL(info.getCategory(), ""));
      row.add(Const.NVL(info.getSource(), "apache"));
      if (includeGav) {
        row.add(formatGav(info));
      }
      boolean onDisk = hopHome != null && OptionalPluginCatalog.isInstalledOnDisk(hopHome, info);
      row.add(onDisk ? "yes" : "");
      row.add(Const.NVL(info.getLastUpdated(), ""));
      String description = Const.NVL(info.getDescription(), "");
      if (!fullDescription) {
        description = CliTable.truncate(description, TABLE_DESCRIPTION_MAX);
      }
      row.add(description);
      return row;
    }

    static String formatGav(OptionalPluginInfo info) {
      String group =
          StringUtils.isNotBlank(info.getGroupId()) ? info.getGroupId() : "org.apache.hop";
      String artifact = Const.NVL(info.getArtifactId(), "");
      String version = StringUtils.isNotBlank(info.getVersion()) ? info.getVersion() : "?";
      return group + ":" + artifact + ":" + version;
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "apply",
      description =
          "Install plugins and dependencies declared in a Hop install spec (hop-env.yaml / .json)."
              + " Optional --prune removes marketplace plugins not listed in the file.")
  static class ApplyCommand extends MarketplaceSubCommand {
    @Option(
        names = {"-f", "--file"},
        required = true,
        description = "Path or https URL of the install spec file (hop-env.yaml or hop-env.json)")
    private String file;

    @Option(
        names = {"--prune"},
        description =
            "Uninstall marketplace-installed plugins that are not listed in the install spec file")
    private boolean prune;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        if (!config.isEnabled()) {
          throw new HopException("Marketplace is disabled in hop-config.json");
        }
        Path hopHome = HopHome.resolve();
        InstallSpecSource source = InstallSpecSource.of(file);
        HopInstallSpec env = source.load();
        ConsoleInstallListener progress = ConsoleInstallListener.forStdOut();
        try {
          new EnvironmentApplier(log, hopHome, config).apply(env, prune, progress);
        } finally {
          // Close off the in-place bar line so what follows starts on a fresh row.
          progress.complete();
        }
        System.out.println(
            "Install spec applied from "
                + source
                + ". Restart Hop (or re-run) so new plugins are loaded.");
        printPendingChanges(hopHome, log);
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        if (log != null) {
          log.logError("Marketplace apply failed", e);
        }
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "apply failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "validate",
      description =
          "Check the local install against a Hop install spec (hop-env.yaml) without installing."
              + " Exit code 1 on drift.")
  static class ValidateCommand extends MarketplaceSubCommand {
    @Option(
        names = {"-f", "--file"},
        description =
            "Path or https URL of the install spec file (hop-env.yaml or hop-env.json; default:"
                + " discover hop-env.* under project/Hop home)")
    private String file;

    @Option(
        names = {"--strict"},
        description = "Also fail if extra marketplace plugins are installed beyond the spec file")
    private boolean strict;

    @Override
    public void run() {
      try {
        Path hopHome = HopHome.resolve();
        InstallSpecSource source = findInstallSpec(hopHome);
        HopInstallSpec env = source.load();
        EnvironmentDrift drift =
            new EnvironmentApplier(log, hopHome, MarketplaceConfig.load()).validate(env);
        boolean hard =
            !drift.getMissingPlugins().isEmpty()
                || !drift.getVersionMismatches().isEmpty()
                || !drift.getMissingDependencies().isEmpty()
                || (strict && !drift.getExtraMarketplacePlugins().isEmpty());
        // populate extras only when strict (validate() currently does not; add here)
        if (strict) {
          addExtraPlugins(hopHome, env, drift);
          hard = hard || !drift.getExtraMarketplacePlugins().isEmpty();
        }
        if (!hard) {
          System.out.println("OK: install spec matches " + source);
          return;
        }
        System.err.println("Install spec drift against " + source + ":");
        System.err.print(drift.formatReport());
        System.err.println("Run: hop marketplace apply -f " + source);
        throw new CommandLine.ExecutionException(new CommandLine(this), "install spec drift");
      } catch (CommandLine.ExecutionException e) {
        throw e;
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "validate failed" : e.getMessage(), e);
      }
    }

    private InstallSpecSource findInstallSpec(Path hopHome) throws HopException {
      if (InstallSpecSource.isUrl(file)) {
        return InstallSpecSource.of(file);
      }
      Path envPath = EnvironmentApplier.resolveEnvironmentFile(hopHome, file);
      if (envPath == null) {
        throw new HopException(
            "No install spec file found. Pass -f hop-env.yaml or set HOP_ENV_FILE.");
      }
      return InstallSpecSource.of(envPath);
    }

    private static void addExtraPlugins(Path hopHome, HopInstallSpec env, EnvironmentDrift drift)
        throws Exception {
      Set<String> desired = new HashSet<>();
      if (env.getPlugins() != null) {
        for (HopInstallSpec.PluginRef ref : env.getPlugins()) {
          if (ref.getArtifactId() != null) {
            desired.add(ref.getArtifactId());
          }
        }
      }
      Path receipts = hopHome.resolve(PluginInstaller.RECEIPTS_DIR);
      if (!Files.isDirectory(receipts)) {
        return;
      }
      try (DirectoryStream<Path> stream = Files.newDirectoryStream(receipts, "*.json")) {
        for (Path f : stream) {
          String name = f.getFileName().toString();
          String id = name.substring(0, name.length() - ".json".length());
          if (!desired.contains(id)) {
            drift.getExtraMarketplacePlugins().add(id);
          }
        }
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "repo",
      description = "Manage marketplace Maven repositories in hop-config.json",
      subcommands = {
        MarketplaceCommand.RepoListCommand.class,
        MarketplaceCommand.RepoAddCommand.class,
        MarketplaceCommand.RepoRemoveCommand.class,
        MarketplaceCommand.RepoSetPrimaryCommand.class,
        MarketplaceCommand.RepoEnableCommand.class,
        MarketplaceCommand.RepoDisableCommand.class,
        MarketplaceCommand.RepoResetDefaultsCommand.class,
        MarketplaceCommand.RepoExportCommand.class,
        MarketplaceCommand.RepoImportCommand.class
      })
  static class RepoCommand extends MarketplaceSubCommand {
    @Override
    public void run() {
      // picocli shows usage when no subcommand
      new CommandLine(this).usage(System.out);
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "list",
      description = "List configured marketplace repositories")
  static class RepoListCommand extends MarketplaceSubCommand {
    @Override
    public void run() {
      MarketplaceConfig config = MarketplaceConfig.load();
      System.out.printf(
          "%-8s %-10s %-8s %-14s %-20s %s%n", "PRIMARY", "ENABLED", "BROWSE", "ID", "NAME", "URL");
      for (MarketplaceRepository repo : config.getRepositories()) {
        if (repo == null) {
          continue;
        }
        System.out.printf(
            "%-8s %-10s %-8s %-14s %-20s %s%n",
            repo.isPrimary() ? "*" : "",
            repo.isEnabled() ? "yes" : "no",
            repo.isBrowse() ? "yes" : "no",
            Const.NVL(repo.getId(), ""),
            Const.NVL(repo.displayName(), ""),
            repo.normalizedUrl());
        if (StringUtils.isNotBlank(repo.getCatalogUrl())) {
          System.out.println("         catalog: " + repo.getCatalogUrl());
        }
      }
      System.out.println();
      System.out.println(
          "Install order: "
              + config.orderedRepositories().stream()
                  .map(MarketplaceRepository::getId)
                  .collect(Collectors.joining(" → ")));
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "add",
      description = "Add a marketplace repository and save hop-config.json")
  static class RepoAddCommand extends MarketplaceSubCommand {
    @Option(
        names = {"--id"},
        required = true,
        description = "Stable repository id (e.g. local-nexus)")
    private String id;

    @Option(
        names = {"--url"},
        required = true,
        description = "Maven base URL (…/repository/hop-plugins/)")
    private String url;

    @Option(
        names = {"--name"},
        description = "Display name")
    private String name;

    @Option(
        names = {"--primary"},
        description = "Make this the primary repository")
    private boolean primary;

    @Option(
        names = {"--username"},
        description = "Optional Basic auth username")
    private String username;

    @Option(
        names = {"--password"},
        description =
            "Optional Basic auth password, stored obfuscated (prefer a ${VARIABLE} or env"
                + " HOP_MARKETPLACE_PASSWORD)")
    private String password;

    @Option(
        names = {"--auth-type"},
        description =
            "How to authenticate: auto (default), none, basic or token. 'none' also suppresses the"
                + " global HOP_MARKETPLACE_* credentials; 'token' sends --password as a bearer"
                + " token")
    private String authType;

    @Option(
        names = {"--browse"},
        description = "Include this repository in marketplace query/GUI discovery")
    private boolean browse;

    @Option(
        names = {"--catalog-url"},
        description = "Optional hop-marketplace-catalog.yaml URL for discovery")
    private String catalogUrl;

    @Option(
        names = {"--browser-type"},
        description =
            "Which API lists plugins when --browse is set: auto (default), nexus, forgejo or"
                + " jfrog. Only needed when the URL does not identify the product")
    private String browserType;

    @Option(
        names = {"--search-query"},
        description = "Optional discovery filter for this repository")
    private String searchQuery;

    @Option(
        names = {"--group-id-filter"},
        description = "Optional Maven groupId filter for discovery")
    private String groupIdFilter;

    @Option(
        names = {"--no-snapshots"},
        description = "Hide SNAPSHOT versions in discovery for this repository")
    private boolean noSnapshots;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        MarketplaceRepository repo =
            new MarketplaceRepository(id, StringUtils.isNotBlank(name) ? name : id, url, primary);
        repo.setUsername(username);
        repo.setPassword(password);
        if (StringUtils.isNotBlank(authType)) {
          repo.setAuthType(authType);
        }
        repo.setBrowse(browse);
        repo.setCatalogUrl(catalogUrl);
        if (StringUtils.isNotBlank(browserType)) {
          repo.setBrowserType(browserType);
        }
        repo.setSearchQuery(searchQuery);
        repo.setGroupIdFilter(groupIdFilter);
        repo.setIncludeSnapshots(!noSnapshots);
        config.addRepository(repo);
        config.save();
        System.out.println(
            "Added repository '"
                + id
                + "'"
                + (primary ? " (primary)" : "")
                + (browse ? " (browse)" : "")
                + " → "
                + repo.normalizedUrl());
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this), e.getMessage() == null ? "repo add failed" : e.getMessage(), e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "export",
      description =
          "Export a repository definition YAML/JSON (shareable; passwords omitted). For company"
              + " marketplace onboarding.")
  static class RepoExportCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ID", description = "Configured repository id")
    private String id;

    @Option(
        names = {"-o", "--output"},
        required = true,
        description = "Output file (.yaml / .yml / .json)")
    private String output;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        MarketplaceRepository repo = config.findRepository(id);
        if (repo == null) {
          throw new HopException("Unknown repository id: " + id);
        }
        Path out = Path.of(output);
        MarketplaceRepositoryDefinition.save(out, repo);
        System.out.println("Wrote repository definition: " + out.toAbsolutePath().normalize());
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo export failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "import",
      description =
          "Import a hop-marketplace-repo.yaml (or URL) into hop-config.json. Upserts by repository"
              + " id; merges plugin metadata when the id already exists.")
  static class RepoImportCommand extends MarketplaceSubCommand {
    @Parameters(
        index = "0",
        paramLabel = "FILE_OR_URL",
        description = "Path or https URL to hop-marketplace-repo.yaml")
    private String fileOrUrl;

    @Option(
        names = {"--primary"},
        description = "Make the imported repository primary")
    private boolean primary;

    @Override
    public void run() {
      try {
        MarketplaceRepository imported = MarketplaceRepositoryDefinition.loadFromUri(fileOrUrl);
        MarketplaceConfig config = MarketplaceConfig.load();
        boolean existed = config.findRepository(imported.getId()) != null;
        // Assess before applying: afterwards the demoted repository is indistinguishable from any
        // other fallback.
        MarketplaceRepositoryDefinition.ImportRisk risk =
            MarketplaceRepositoryDefinition.assess(config, imported);
        MarketplaceRepositoryDefinition.applyToConfig(config, imported, primary);
        config.save();
        System.out.println(
            (existed ? "Updated" : "Imported")
                + " repository '"
                + imported.getId()
                + "' → "
                + imported.normalizedUrl()
                + (imported.isBrowse() ? " (browse enabled)" : ""));
        // Importing one repository should not silently change which one installs try first.
        if (risk.takesOverPrimary() && !primary) {
          System.out.println(
              "WARNING: the definition set '"
                  + imported.getId()
                  + "' as the primary repository, replacing '"
                  + risk.currentPrimaryName()
                  + "'. Installs now try it first. Use 'marketplace repo set-primary' to change"
                  + " that back.");
        }
        if (risk.noPublicFallback()) {
          System.out.println(
              "WARNING: neither the Apache nor the Maven Central repository is configured and"
                  + " enabled, so there is no public repository to fall back on.");
        }
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo import failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "remove",
      description = "Remove a marketplace repository by id")
  static class RepoRemoveCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ID", description = "Repository id")
    private String id;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        config.removeRepository(id);
        config.save();
        System.out.println("Removed repository '" + id + "'");
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo remove failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "set-primary",
      description = "Set the primary marketplace repository")
  static class RepoSetPrimaryCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ID", description = "Repository id")
    private String id;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        config.setPrimary(id);
        config.save();
        System.out.println("Primary marketplace repository is now '" + id + "'");
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo set-primary failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "enable",
      description = "Enable a repository in the fallback chain")
  static class RepoEnableCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ID")
    private String id;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        config.setEnabled(id, true);
        config.save();
        System.out.println("Enabled repository '" + id + "'");
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo enable failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "disable",
      description = "Disable a repository (skip in fallback chain)")
  static class RepoDisableCommand extends MarketplaceSubCommand {
    @Parameters(index = "0", paramLabel = "ID")
    private String id;

    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        config.setEnabled(id, false);
        config.save();
        System.out.println("Disabled repository '" + id + "'");
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo disable failed" : e.getMessage(),
            e);
      }
    }
  }

  @Command(
      mixinStandardHelpOptions = true,
      name = "reset-defaults",
      description = "Reset repositories to ASF primary + Maven Central fallback")
  static class RepoResetDefaultsCommand extends MarketplaceSubCommand {
    @Override
    public void run() {
      try {
        MarketplaceConfig config = MarketplaceConfig.load();
        config.resetToDefaults();
        config.save();
        System.out.println(
            "Marketplace repositories reset to ASF primary + Maven Central fallback.");
        for (MarketplaceRepository repo : config.getRepositories()) {
          System.out.println(
              (repo.isPrimary() ? "* " : "  ") + repo.getId() + "  " + repo.normalizedUrl());
        }
      } catch (Exception e) {
        System.err.println(CONST_ERROR + e.getMessage());
        throw new CommandLine.ExecutionException(
            new CommandLine(this),
            e.getMessage() == null ? "repo reset-defaults failed" : e.getMessage(),
            e);
      }
    }
  }
}
