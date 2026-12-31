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

package org.apache.hop.mcp.command;

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.OutputStream;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.config.McpServeTransport;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.mcp.serve.McpCallerTools;
import org.apache.hop.mcp.serve.McpHttpServer;
import org.apache.hop.mcp.serve.McpHttpSettings;
import org.apache.hop.mcp.serve.McpProposals;
import org.apache.hop.mcp.serve.McpRedactor;
import org.apache.hop.mcp.serve.McpScope;
import org.apache.hop.mcp.serve.McpStdioServer;
import org.apache.hop.mcp.serve.McpStdout;
import org.apache.hop.mcp.serve.McpTokenVerifier;
import org.apache.hop.mcp.serve.McpToolSet;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * {@code hop mcp}: create the knowledge store of an MCP configuration, harvest the Hop installation
 * and the enabled project into it, and serve it to MCP clients over STDIO or Streamable HTTP.
 */
@Getter
@Setter
@Command(
    name = "mcp",
    mixinStandardHelpOptions = true,
    versionProvider = HopVersionProvider.class,
    description =
        "Fill the knowledge store of an MCP configuration and serve it. 'init' creates the store,"
            + " 'harvest' writes what changed in the Hop installation and the project chosen with"
            + " -j or -e, 'serve' answers MCP clients over stdin and stdout or over HTTP.")
@HopCommand(
    id = "mcp",
    description = "Harvest Hop and a project into an MCP knowledge store, and serve it")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class McpCommand implements Callable<Integer>, IHopCommand, IHasHopMetadataProvider {

  public static final String ACTION_INIT = "init";
  public static final String ACTION_HARVEST = "harvest";
  public static final String ACTION_SERVE = "serve";

  @Parameters(index = "0", paramLabel = "<action>", description = "init, harvest or serve")
  private String action;

  @Option(
      names = {"-n", "--name"},
      required = true,
      paramLabel = "<configuration>",
      description = "The name of the MCP configuration, in the project's metadata")
  private String configurationName;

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
    // -j and -e, from the projects plugin, as hop run and the other commands have them.
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_MCP);
  }

  /**
   * {@code hop mcp serve} speaks MCP on stdout: Hop's start-up lines go to stderr. That's so over
   * HTTP too, as the transport is only known once the configuration is loaded.
   */
  @Override
  public boolean isStdoutReserved() {
    return ACTION_SERVE.equals(action);
  }

  @Override
  public Integer call() {
    ILogChannel log = new LogChannel("hop-mcp");
    try {
      if (ACTION_SERVE.equals(action)) {
        return serve(log);
      }
      if (!ACTION_INIT.equals(action) && !ACTION_HARVEST.equals(action)) {
        System.err.println("Unknown action '" + action + "': use init, harvest or serve");
        return 1;
      }
      enableProject(log);
      McpConfiguration configuration = loadConfiguration();
      McpHarvester harvester = new McpHarvester(log, variables, metadataProvider);
      if (ACTION_INIT.equals(action)) {
        harvester.initialize(configuration);
        System.out.println("Knowledge store '" + configuration.getKnowledgeStore() + "' is ready");
      } else {
        McpHarvester.Result result = harvester.harvest(configuration);
        System.out.println(
            "Harvested into '"
                + configuration.getKnowledgeStore()
                + "': "
                + result.added()
                + " added, "
                + result.updated()
                + " updated, "
                + result.removed()
                + " removed, "
                + result.unchanged()
                + " unchanged"
                + (result.removedProjects() > 0
                    ? " (" + result.removedProjects() + " unregistered projects removed)"
                    : ""));
      }
      return 0;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return 1;
    } catch (Exception e) {
      log.logError("hop mcp " + StringUtils.defaultString(action) + " failed", e);
      return 1;
    }
  }

  /**
   * Serve the knowledge store: over STDIO until the client closes stdin, over HTTP until Hop is
   * stopped. Stdout carries the protocol only over STDIO, so it is taken before anything else can
   * write to it.
   */
  private int serve(ILogChannel log) throws HopException, InterruptedException {
    OutputStream protocol = McpStdout.reserve();
    enableProject(log);
    McpConfiguration configuration = loadConfiguration();
    String project =
        StringUtils.trimToNull(variables.getVariable(McpHarvester.VARIABLE_PROJECT_NAME));
    boolean http = configuration.getServeTransport() == McpServeTransport.STREAMABLE_HTTP;
    // Checked before the store is opened, so a wrong setting is told first.
    McpHttpSettings httpSettings = http ? McpHttpSettings.of(configuration, variables) : null;
    try (IMcpKnowledgeStoreConnection connection =
        configuration.connectKnowledgeStore(log, variables, metadataProvider)) {
      connection.initialize();
      McpRedactor redactor = new McpRedactor(variables.resolve(configuration.getRedactPatterns()));
      String projectHome =
          StringUtils.trimToNull(variables.getVariable(McpHarvester.VARIABLE_PROJECT_HOME));
      boolean inProject = project != null && projectHome != null;
      Set<McpScope> scopes = scopes(log, configuration, inProject);
      // The files of the project are only read with a project and a scope that reads them
      boolean files =
          inProject
              && (scopes.contains(McpScope.READ)
                  || scopes.contains(McpScope.PROPOSE)
                  || scopes.contains(McpScope.RUN));
      String served =
          "knowledge store '"
              + configuration.getKnowledgeStore()
              + "' for "
              + (project == null ? "the Hop installation" : "project '" + project + "'");
      // Closing it stops what it still runs
      try (McpToolSet toolSet =
          McpToolSet.builder()
              .scopes(scopes)
              .projectName(project)
              .projectHome(projectHome)
              .variables(variables)
              .metadataProvider(metadataProvider)
              .excludedFiles(files ? configuration.excludedFilesPattern(variables) : null)
              .redactor(redactor)
              .proposals(
                  scopes.contains(McpScope.PROPOSE)
                      ? new McpProposals(proposalExpiry(configuration, log))
                      : null)
              .knowledgeStore(connection)
              .log(log)
              .build()) {
        // Also when Hop is told to end by a signal, as when its terminal is closed
        Thread onExit = new Thread(toolSet::close, "hop-mcp-stop-executions");
        Runtime.getRuntime().addShutdownHook(onExit);
        try {
          if (http) {
            serveHttp(log, configuration, httpSettings, toolSet, served, project);
          } else {
            McpStdioServer server = new McpStdioServer();
            List<SyncToolSpecification> tools = toolSet.tools(server.getJsonMapper());
            warnWithoutTools(log, configuration, tools.isEmpty());
            log.logBasic("Serving " + served + " over stdin and stdout");
            server.serve(System.in, protocol, tools, McpStdioServer.instructions(project, tools));
          }
        } finally {
          forget(onExit);
        }
      }
    }
    return 0;
  }

  private static void forget(Thread shutdownHook) {
    try {
      Runtime.getRuntime().removeShutdownHook(shutdownHook);
    } catch (IllegalStateException e) {
      // Hop is ending already, and the hook runs
    }
  }

  /**
   * The scopes to serve: those the configuration allows, without the ones there is nothing to serve
   * with. Each one left out is logged.
   */
  private static Set<McpScope> scopes(
      ILogChannel log, McpConfiguration configuration, boolean inProject) {
    Set<McpScope> scopes = EnumSet.noneOf(McpScope.class);
    if (configuration.isReadScope()) {
      scopes.add(McpScope.READ);
    }
    if (configuration.isProposeScope()) {
      if (inProject) {
        scopes.add(McpScope.PROPOSE);
      } else {
        logNoProject(log, configuration, "propose");
      }
    }
    if (configuration.isApplyScope()) {
      if (!configuration.isProposeScope()) {
        log.logError(
            "MCP configuration '"
                + configuration.getName()
                + "' allows the apply scope without the propose scope: there are no proposals to"
                + " apply");
      } else if (inProject) {
        // Without an active project, the propose scope already said so
        scopes.add(McpScope.APPLY);
      }
    }
    if (configuration.isRunScope()) {
      if (inProject) {
        scopes.add(McpScope.RUN);
      } else {
        logNoProject(log, configuration, "run");
      }
    }
    return scopes;
  }

  private static void logNoProject(ILogChannel log, McpConfiguration configuration, String scope) {
    log.logError(
        "MCP configuration '"
            + configuration.getName()
            + "' allows the "
            + scope
            + " scope, but no project is active: enable one with -j or -e");
  }

  /** How long proposals are kept: the configured minutes, or the default. */
  private Duration proposalExpiry(McpConfiguration configuration, ILogChannel log) {
    String minutes = variables.resolve(configuration.getProposalExpiryMinutes());
    long value = Const.toLong(StringUtils.trim(minutes), -1L);
    if (value <= 0) {
      if (StringUtils.isNotBlank(minutes)) {
        log.logError(
            "The proposal expiry of MCP configuration '"
                + configuration.getName()
                + "' is not a number of minutes: '"
                + minutes
                + "'; proposals are kept for "
                + McpProposals.DEFAULT_EXPIRY.toMinutes()
                + " minutes");
      }
      return McpProposals.DEFAULT_EXPIRY;
    }
    return Duration.ofMinutes(value);
  }

  private void serveHttp(
      ILogChannel log,
      McpConfiguration configuration,
      McpHttpSettings settings,
      McpToolSet toolSet,
      String served,
      String project)
      throws HopException, InterruptedException {
    McpTokenVerifier verifier =
        new McpTokenVerifier(settings.issuer(), settings.audience(), settings.jwksUrl());
    try (McpHttpServer server = new McpHttpServer(log, settings, verifier)) {
      Map<McpScope, McpCallerTools> tools = toolSet.forCallers(server.getJsonMapper());
      warnWithoutTools(log, configuration, tools.isEmpty());
      if (!settings.isLoopback()) {
        log.logBasic(
            "Listening on "
                + settings.host()
                + " without TLS: put a reverse proxy with TLS in front of it, as access tokens"
                + " must not travel in clear text");
      }
      server.startForCallers(
          tools,
          McpStdioServer.instructions(
              project,
              tools.values().stream().flatMap(scope -> scope.definitions().stream()).toList()));
      log.logBasic(
          "Serving "
              + served
              + " on "
              + server.getLocalUrl()
              + " as "
              + settings.resource()
              + ", for access tokens of "
              + settings.issuer());
      server.join();
    }
  }

  private static void warnWithoutTools(
      ILogChannel log, McpConfiguration configuration, boolean noTools) {
    if (noTools) {
      log.logError(
          "MCP configuration '"
              + configuration.getName()
              + "' allows no scope: the server offers no tools");
    }
  }

  private void enableProject(ILogChannel log) throws HopException {
    if (cmd == null) {
      return;
    }
    for (Object mixin : cmd.getMixins().values()) {
      if (mixin instanceof IConfigOptions options) {
        options.handleOption(log, this, variables);
      }
    }
  }

  private McpConfiguration loadConfiguration() throws HopException {
    String name = variables.resolve(configurationName);
    McpConfiguration configuration =
        metadataProvider == null
            ? null
            : metadataProvider.getSerializer(McpConfiguration.class).load(name);
    if (configuration == null) {
      throw new HopException("MCP configuration '" + name + "' doesn't exist");
    }
    return configuration;
  }
}
