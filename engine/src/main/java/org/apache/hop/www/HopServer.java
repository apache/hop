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

package org.apache.hop.www;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.Result;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.plugins.JarCache;
import org.apache.hop.core.security.CrossSitePolicy;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.KeyValueOptions;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.HopMetadataUtil;
import org.apache.hop.metadata.util.SharedMetadata;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.TransformStatus;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

@SuppressWarnings("java:S106")
@Getter
@Setter
@Command(
    versionProvider = HopVersionProvider.class,
    mixinStandardHelpOptions = true,
    description = "Run a Hop server")
@HopCommand(id = "server", description = "Run a Hop server")
public class HopServer implements Runnable, IHasHopMetadataProvider, IHopCommand {
  private static final Class<?> PKG = HopServer.class;
  private static final String CONST_FOUND = " found.";
  private static final String CONST_SPACE = "        ";
  private static final String CONST_USAGE_EXAMPLE = "HopServer.Usage.Example";

  @Parameters(description = "One XML configuration file or a hostname and port", arity = "0..2")
  private List<String> parameters;

  @picocli.CommandLine.Option(
      names = {"-p", "--password"},
      description =
          "The server password.  Required for administrative operations only, not for starting the server.")
  private String password;

  @picocli.CommandLine.Option(
      names = {"-u", "--userName"},
      description =
          "The server user name.  Required for administrative operations only, not for starting the server.")
  private String username;

  @picocli.CommandLine.Option(
      names = {"-l", "--level"},
      description =
          "The debug level, one of NOTHING, ERROR, MINIMAL, BASIC, DETAILED, DEBUG, ROWLEVEL")
  private String level;

  @CommandLine.Option(
      names = {"-s", "--system-properties"},
      description =
          "A list of KEY=VALUE pairs (default separator: comma). "
              + "For values containing the separator, wrap in double quotes, e.g. -s 'key1=\"value1,value2\"'")
  private String[] systemProperties = null;

  @CommandLine.Option(
      names = {"-ss", "--system-properties-separator"},
      description =
          "The separator between the KEY=VALUE pairs of --system-properties (default is ,)")
  private String systemPropertiesSeparator = null;

  @CommandLine.Option(
      names = {"-gs", "--general-status"},
      description = "List the general status of the server")
  private boolean generalStatus;

  @CommandLine.Option(
      names = {"-ps", "--pipeline-status"},
      description = "List the status of the pipeline with this name (also specify the -id option)")
  private String pipelineName;

  @CommandLine.Option(
      names = {"-ws", "--workflow-status"},
      description = "List the status of the workflow with this name (also specify the -id option)")
  private String workflowName;

  @CommandLine.Option(
      names = {"-id"},
      description = "Specify the ID of the pipeline or workflow to query")
  private String id;

  @CommandLine.Option(
      names = {"-n", "--server-name"},
      description = "The name of the server to start as defined in the metadata.")
  private String serverName;

  @CommandLine.Option(
      names = {"-a", "--auth"},
      description = "Does the Hop web server have authentication enabled")
  private Boolean enableAuth;

  @CommandLine.Option(
      names = {"-xs", "--cross-site-policy"},
      description =
          "Which browser requests this server accepts, based on the Sec-Fetch-Site header: "
              + "'same-site' (the default) rejects cross-site requests, 'same-origin' also rejects "
              + "same-site ones, and 'off' disables the check. Clients that send no Sec-Fetch-* "
              + "headers, such as hop-run or the Hop GUI, are never affected. Can also be set with "
              + "the HOP_SERVER_CROSS_SITE_POLICY environment variable.",
      defaultValue = "${env:HOP_SERVER_CROSS_SITE_POLICY:-same-site}")
  private String crossSitePolicy;

  @CommandLine.Option(
      names = {"-swt", "--shutdown-timeout"},
      description =
          "The maximum number of seconds to wait for running pipelines and workflows to finish "
              + "when the server shuts down. 0 (the default) shuts down immediately without "
              + "waiting. Can also be set with the HOP_SERVER_SHUTDOWN_TIMEOUT environment variable.",
      defaultValue = "${env:HOP_SERVER_SHUTDOWN_TIMEOUT:-0}")
  private long shutdownTimeout;

  private WebServer webServer;
  private HopServerConfig config;
  private boolean allOK;

  private IVariables variables;
  private picocli.CommandLine cmd;
  private ILogChannel log;
  private MultiMetadataProvider metadataProvider;
  private Boolean joinOverride;
  private String realFilename;

  /**
   * When the server exits normally (its run loop returns) this stays true and the VM shutdown hook
   * is removed. When the VM shutdown hook itself triggers the shutdown it is set to false so the
   * hook is not removed while the shutdown sequence is already running.
   */
  private boolean jvmExit = true;

  public HopServer() {
    this.config = new HopServerConfig();
    this.joinOverride = null;

    HopServerMeta defaultServer =
        new HopServerMeta("local8080", "localhost", "8080", "cluster", "cluster");
    this.config.setHopServer(defaultServer);
    this.config.setJoining(true);
  }

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;

    HopClientEnvironment.getInstance().setClient(HopClientEnvironment.ClientType.SERVER);
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_SERVER);

    // Add optional metadata folder (legacy)
    //
    addMetadataFolderProvider();
  }

  public void runHopServer() throws Exception {
    allOK = true;

    HopServerSingleton.setHopServerConfig(config);
    log = HopServerSingleton.getInstance().getLog();

    final PipelineMap pipelineMap = HopServerSingleton.getInstance().getPipelineMap();
    pipelineMap.setHopServerConfig(config);
    final WorkflowMap workflowMap = HopServerSingleton.getInstance().getWorkflowMap();
    workflowMap.setHopServerConfig(config);

    HopServerMeta hopServer = config.getHopServer();

    String hostname = hopServer.getHostname();
    int port = WebServer.DEFAULT_PORT;
    if (!Utils.isEmpty(hopServer.getPort())) {
      port = parsePort(hopServer);
    }

    if (allOK) {
      // Expose the hop-server.xml details as Internal.Server.* variables so they
      // are inherited by pipelines and workflows executing on this server.
      config.setInternalHopServerVariables(config.getVariables(), port);
      config.setInternalHopServerVariables(variables, port);

      boolean shouldJoin = config.isJoining();
      if (joinOverride != null) {
        shouldJoin = joinOverride;
      }

      Thread shutdownHook = new ShutdownHook();
      try {
        // Register a virtual-machine shutdown hook to stop the Hop server gracefully.
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        this.webServer =
            new WebServer(
                log,
                pipelineMap,
                workflowMap,
                hostname,
                port,
                config.getPasswordFile(),
                hopServer.getSslConfig());
        // Fail before listening rather than starting with a security control the operator
        // believes is configured but is not.
        webServer.setCrossSitePolicy(CrossSitePolicy.parse(crossSitePolicy));

        // A previous server in this JVM may have left admission closed. Reopen it before Jetty
        // begins accepting requests for this server.
        HopServerSingleton.setServerShuttingDown(false);
        webServer.start();

        HopServerSingleton.setHopServer(this);

        // Right after the Hop server has started and is fully functional
        try {
          ExtensionPointHandler.callExtensionPoint(
              log, variables, HopExtensionPoint.HopServerStartup.id, this);
        } catch (Exception e) {
          // Log error but continue regular operations to make sure HopServer continues to run
          // properly.
          log.logError("Error calling extension point HopServerStartup", e);
        }

        if (shouldJoin) {
          webServer.join();
          webServer = null;
        }

        HopServerSingleton.setHopServer(null);

        // Right after the Hop server shutdown
        try {
          ExtensionPointHandler.callExtensionPoint(
              log, variables, HopExtensionPoint.HopServerTerminate.id, this);
        } catch (Exception e) {
          // Log error but continue regular operations to make sure HopServer continues to run
          // properly.
          log.logError("Error calling extension point HopServerTerminate", e);
        }
      } finally {
        // Shutdown hooks cannot be removed once the shutdown sequence is started.
        if (jvmExit) {
          Runtime.getRuntime().removeShutdownHook(shutdownHook);
        }
      }
    }
  }

  /** Gracefully shut down the running Hop web server. */
  public void shutdown() {
    if (webServer != null) {
      // From now on the server refuses new work (adding/running pipelines, workflows, ...) but
      // keeps serving status requests.
      HopServerSingleton.setServerShuttingDown(true);

      // Right before the Hop server will shut down
      try {
        ExtensionPointHandler.callExtensionPoint(
            log, variables, HopExtensionPoint.HopServerShutdown.id, this);
      } catch (Exception e) {
        // Log error but continue regular operations to make sure HopServer can be shut down
        // properly.
        log.logError("Error calling extension point HopServerShutdown", e);
      }

      // Wait for running pipelines and workflows to finish, up to the configured timeout.
      awaitRunningExecutions();

      webServer.stop();
    }
  }

  /**
   * Wait until all running pipelines and workflows on this server have finished, or until the
   * configured shutdown timeout (in seconds) has elapsed. A timeout of 0 (the default) shuts down
   * immediately without waiting.
   */
  private void awaitRunningExecutions() {
    if (shutdownTimeout <= 0) {
      log.logBasic(
          "Shutdown timeout is 0; stopping the server immediately without waiting for running "
              + "pipelines and workflows to finish. Set --shutdown-timeout (or "
              + "HOP_SERVER_SHUTDOWN_TIMEOUT) to a number of seconds to wait for them.");
      return;
    }

    HopServerSingleton singleton = HopServerSingleton.getInstance();
    PipelineMap pipelineMap = singleton.getPipelineMap();
    WorkflowMap workflowMap = singleton.getWorkflowMap();

    long deadline = System.currentTimeMillis() + shutdownTimeout * 1000L;
    log.logBasic(
        "Waiting up to "
            + shutdownTimeout
            + " seconds for running pipelines and workflows to finish before shutting down.");

    int running;
    while ((running = countRunningExecutions(pipelineMap, workflowMap)) > 0
        && System.currentTimeMillis() < deadline) {
      log.logBasic(running + " pipeline(s)/workflow(s) still running, waiting for completion...");
      try {
        Thread.sleep(5000L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    running = countRunningExecutions(pipelineMap, workflowMap);
    if (running > 0) {
      log.logBasic(
          "Shutdown wait time elapsed while "
              + running
              + " pipeline(s)/workflow(s) are still running; stopping the server now.");
    } else {
      log.logBasic("All pipelines and workflows have finished; stopping the server.");
    }
  }

  /**
   * @return the number of pipelines and workflows that are currently running on this server
   */
  private int countRunningExecutions(PipelineMap pipelineMap, WorkflowMap workflowMap) {
    int running = 0;
    for (HopServerObjectEntry entry : pipelineMap.getPipelineObjects()) {
      IPipelineEngine<PipelineMeta> pipeline = pipelineMap.getPipeline(entry);
      if (pipeline != null && !pipeline.isFinished() && !pipeline.isStopped()) {
        running++;
      }
    }
    for (HopServerObjectEntry entry : workflowMap.getWorkflowObjects()) {
      IWorkflowEngine<WorkflowMeta> workflow = workflowMap.getWorkflow(entry);
      if (workflow != null && !workflow.isFinished() && !workflow.isStopped()) {
        running++;
      }
    }
    return running;
  }

  /** Virtual-machine shutdown hook that stops the Hop server gracefully (e.g. on Ctrl-C). */
  private class ShutdownHook extends Thread {
    @Override
    public void run() {
      log.logDetailed("Shutting down the Hop server...");
      // We are already in the JVM shutdown sequence, so the hook must not be removed again.
      jvmExit = false;
      shutdown();
    }
  }

  private int parsePort(HopServerMeta hopServer) {
    try {
      return Integer.parseInt(hopServer.getPort());
    } catch (Exception e) {
      log.logError(
          BaseMessages.getString(
              PKG, "HopServer.Error.CanNotPartPort", hopServer.getHostname(), hopServer.getPort()),
          e);
      allOK = false;
    }
    return -1;
  }

  @Override
  public void run() {
    try {
      System.setProperty(Const.HOP_PLATFORM_RUNTIME, "SERVER");
      log = new LogChannel("HopServer");
      log.setLogLevel(determineLogLevel());
      log.logDetailed("Start of Hop Server");

      // Allow plugins to modify the elements loaded so far, before the server is started
      //
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.HopServerInit.id, this);

      // Handle the options of the configuration plugins
      //
      Map<String, Object> mixins = cmd.getMixins();
      for (String key : mixins.keySet()) {
        Object mixin = mixins.get(key);
        if (mixin instanceof IConfigOptions configOptions) {
          configOptions.handleOption(log, this, variables);
        }
      }

      // If the server name was specified we make it look like 2 parameters were specified
      //
      if (CollectionUtils.isEmpty(parameters) && StringUtils.isNotEmpty(serverName)) {
        setupByServerName();
      }

      // Build the server configuration from the options...
      //
      // Load from an XML file that describes the complete configuration...
      //
      if (CollectionUtils.size(parameters) == 1) {
        setupByFileName();
      }

      if (CollectionUtils.size(parameters) == 2
          && StringUtils.isNotEmpty(parameters.get(0))
          && StringUtils.isNotEmpty(parameters.get(1))) {
        String hostname = parameters.get(0);
        String port = parameters.get(1);

        setupByHostNameAndPort(hostname, port);
      }

      // Root-level options such as --project / --environment enable the project before this
      // subcommand runs. Use that metadata provider when it was rebuilt against the project folder.
      //
      MultiMetadataProvider instanceProvider = HopMetadataInstance.getMetadataProvider();
      if (instanceProvider != null
          && StringUtils.isNotEmpty(variables.getVariable(Const.HOP_METADATA_FOLDER))) {
        metadataProvider = instanceProvider;
      }

      // Pass the variables and metadata provider. setupByFileName / setupByHostNameAndPort
      // replace this.config with a new HopServerConfig whose constructor variables do not
      // contain PROJECT_HOME; reconnect the space that enableProject() just populated.
      //
      config.setVariables(variables);
      config.setMetadataProvider(metadataProvider);

      logEnabledProjectVariables();

      // enable auth
      if (this.enableAuth != null) {
        config.getHopServer().setEnableAuth(this.enableAuth);
      }

      // See if we need to add the metadata folder (legacy)
      //
      addMetadataFolderProvider();

      // Only query?
      //
      if (handleQueryOptions()) {
        System.exit(0);
      }

      // At long last, run the actual server...
      //
      runHopServer();
    } catch (Exception e) {
      throw new picocli.CommandLine.ExecutionException(
          cmd, "There was an error during the startup of the Hop server", e);
    }
  }

  private void setupByHostNameAndPort(String hostname, String port) {
    HopServerMeta hopServer = new HopServerMeta(hostname + ":" + port, hostname, port, null, null);

    config = new HopServerConfig();
    config.setHopServer(hopServer);
    config.setJoining(true);
  }

  private void setupByFileName() throws HopException {
    // Calculate the filename, allow plugins to intervene...
    //
    calculateRealFilename();
    FileObject file = HopVfs.getFileObject(realFilename);
    Document document = XmlHandler.loadXmlFile(file);
    Node configNode = XmlHandler.getSubNode(document, HopServerConfig.XML_TAG);
    config = new HopServerConfig(new LogChannel("Hop server config"), configNode);
    config.setFilename(parameters.get(0));
  }

  private void setupByServerName() throws HopException {
    IHopMetadataSerializer<HopServerMeta> serializer =
        metadataProvider.getSerializer(HopServerMeta.class);
    String name = variables.resolve(serverName);
    HopServerMeta hopServer = serializer.load(name);
    if (hopServer == null) {
      throw new HopException(
          "Unable to find Hop Server '" + name + "' couldn't be found in the server metadata");
    }
    String hostname = variables.resolve(hopServer.getHostname());
    String port = variables.resolve(hopServer.getPort());
    parameters = List.of(Const.NVL(hostname, ""), Const.NVL(port, ""));
  }

  private boolean handleQueryOptions() {
    boolean queried = false;
    try {
      // Handle username / password
      //
      if (generalStatus
          || StringUtils.isNotEmpty(pipelineName)
          || StringUtils.isNotEmpty(workflowName)) {
        if (StringUtils.isEmpty(username) || StringUtils.isEmpty(password)) {
          throw new HopException(
              "Please specify the username and password to query the server status");
        }
        config.getHopServer().setUsername(variables.resolve(username));
        config.getHopServer().setPassword(variables.resolve(password));
      }

      if (generalStatus) {
        queried = true;
        HopServerStatus status =
            new RemoteHopServer(config.getHopServer()).requestServerStatus(variables);
        // List the pipelines...
        //
        System.out.println("Pipelines: " + status.getPipelineStatusList().size() + CONST_FOUND);
        for (HopServerPipelineStatus pipelineStatus : status.getPipelineStatusList()) {
          printPipelineStatus(pipelineStatus, false);
        }
        System.out.println();
        // List the workflows...
        //
        System.out.println("Workflows: " + status.getWorkflowStatusList().size() + CONST_FOUND);
        for (HopServerWorkflowStatus workflowStatus : status.getWorkflowStatusList()) {
          printWorkflowStatus(workflowStatus, false);
        }
      } else if (StringUtils.isNotEmpty(pipelineName)) {
        queried = true;
        if (StringUtils.isEmpty(id)) {
          throw new HopException(
              "Please specify the ID of the pipeline execution to see its status.");
        }
        HopServerPipelineStatus pipelineStatus =
            new RemoteHopServer(config.getHopServer())
                .requestPipelineStatus(variables, pipelineName, id, 0);
        printPipelineStatus(pipelineStatus, true);
      } else if (StringUtils.isNotEmpty(workflowName)) {
        queried = true;
        if (StringUtils.isEmpty(id)) {
          throw new HopException(
              "Please specify the ID of the workflow execution to see its status.");
        }
        HopServerWorkflowStatus workflowStatus =
            new RemoteHopServer(config.getHopServer())
                .requestWorkflowStatus(variables, workflowName, id, 0);
        printWorkflowStatus(workflowStatus, true);
      }

    } catch (Exception e) {
      log.logError("Error querying server", e);
      System.exit(8);
    }
    return queried;
  }

  private void printPipelineStatus(HopServerPipelineStatus pipelineStatus, boolean printDetails) {
    Result result = pipelineStatus.getResult();
    System.out.println("  ID: " + pipelineStatus.getId());
    System.out.println("      Name:     " + pipelineStatus.getPipelineName());
    System.out.println("      Status:   " + pipelineStatus.getStatusDescription());
    System.out.println("      Start:    " + formatDate(pipelineStatus.getExecutionStartDate()));
    System.out.println("      End:      " + formatDate(pipelineStatus.getExecutionEndDate()));
    System.out.println("      Log date: " + formatDate(pipelineStatus.getLogDate()));
    if (result != null) {
      System.out.println("      Errors:   " + result.getNrErrors());
    }
    if (printDetails) {
      // Print logging & transform metrics
      //
      System.out.println(
          "      Transforms: " + pipelineStatus.getTransformStatusList().size() + CONST_FOUND);
      int nr = 1;
      for (TransformStatus transformStatus : pipelineStatus.getTransformStatusList()) {
        System.out.println(CONST_SPACE + nr++);
        System.out.println("          Name:      " + transformStatus.getTransformName());
        System.out.println("          Copy:      " + transformStatus.getCopy());
        System.out.println("          Status:    " + transformStatus.getStatusDescription());
        System.out.println("          Input:     " + transformStatus.getLinesInput());
        System.out.println("          Output:    " + transformStatus.getLinesOutput());
        System.out.println("          Read:      " + transformStatus.getLinesRead());
        System.out.println("          Written:   " + transformStatus.getLinesWritten());
        System.out.println("          Rejected:  " + transformStatus.getLinesRejected());
        System.out.println("          Updated:   " + transformStatus.getLinesUpdated());
        System.out.println("          Errors:    " + transformStatus.getErrors());
      }
      printLoggingString(pipelineStatus.getLoggingString());
    }
  }

  private void printLoggingString(String loggingString) {
    if (StringUtils.isEmpty(loggingString)) {
      return;
    }
    System.out.println("      Logging: ");
    String[] lines = loggingString.split("\n");
    for (String line : lines) {
      System.out.println("          " + line);
    }
  }

  private void printWorkflowStatus(HopServerWorkflowStatus workflowStatus, boolean printDetails) {
    Result result = workflowStatus.getResult();
    System.out.println("  ID: " + workflowStatus.getId());
    System.out.println("      Name:     " + workflowStatus.getWorkflowName());
    System.out.println("      Status:   " + workflowStatus.getStatusDescription());
    System.out.println("      Log date: " + formatDate(workflowStatus.getLogDate()));
    if (result != null) {
      System.out.println("      Result:   " + result.isResult());
      System.out.println("      Errors:   " + result.getNrErrors());
    }
    if (printDetails) {
      printLoggingString(workflowStatus.getLoggingString());
    }
  }

  private String formatDate(Date date) {
    if (date == null) {
      return "-";
    }
    return XmlHandler.date2string(date);
  }

  /**
   * This way we can actually use environment variables to parse the real filename. We also allow
   * plugins to look for the filename. In our case, relative to a project folder for example.
   */
  private void calculateRealFilename() throws HopException {
    realFilename = variables.resolve(parameters.get(0));

    ExtensionPointHandler.callExtensionPoint(
        log, variables, HopExtensionPoint.HopServerCalculateFilename.id, this);
  }

  private LogLevel determineLogLevel() {
    return LogLevel.lookupCode(variables.resolve(level));
  }

  public void applySystemProperties() {
    KeyValueOptions.applySystemProperties(systemProperties, systemPropertiesSeparator);
  }

  private void buildVariableSpace() {
    // Also grabs the system properties from hop.config.
    //
    variables = Variables.getADefaultVariableSpace();
  }

  public static void main(String[] args) {
    HopEnvironment.startLoggingBackend(args);

    String[] arguments =
        Stream.of(args)
            .flatMap(a -> Stream.of(a.split("(?=--)")))
            .filter(a -> !a.isEmpty())
            .toArray(String[]::new);

    HopServer hopServer = new HopServer();

    try {
      // Create the command line options...
      //
      picocli.CommandLine cmd = new picocli.CommandLine(hopServer);
      hopServer.setCmd(cmd);

      // The system properties are needed before the plugins and their options are loaded
      //
      KeyValueOptions.parseBeforeStartup(new picocli.CommandLine(hopServer), arguments);

      // Apply the system properties to the JVM
      //
      hopServer.applySystemProperties();

      // Initialize the Hop environment: load plugins and more
      //
      HopClientEnvironment.getInstance().setClient(HopClientEnvironment.ClientType.SERVER);
      HopEnvironment.init();

      // Picks up the system settings in the variables
      //
      hopServer.buildVariableSpace();

      // Clear the jar file cache so that we don't waste memory...
      //
      JarCache.getInstance().clear();

      // Set up the metadata to use. Shared metadata is installed first so it is on every stack
      // this server builds, including one replaced when a project is enabled.
      //
      SharedMetadata.install(hopServer.variables);
      hopServer.metadataProvider =
          HopMetadataUtil.getStandardHopMetadataProvider(hopServer.variables);
      HopMetadataInstance.setMetadataProvider(hopServer.metadataProvider);

      // Now add server configuration plugins...
      //
      Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_SERVER);

      // Add optional metadata folder (legacy)
      //
      hopServer.addMetadataFolderProvider();

      // This will calculate the option values and put them in HopRun or the plugin classes
      //
      picocli.CommandLine.ParseResult parseResult = cmd.parseArgs(arguments);

      if (picocli.CommandLine.printHelpIfRequested(parseResult)) {
        printExtraUsageExamples();
        System.exit(1);
      } else {
        hopServer.run();

        // If we exit now it's because the server was stopped and this is not an error
        //
        System.exit(0);
      }
    } catch (picocli.CommandLine.ParameterException e) {
      System.err.println(e.getMessage());
      hopServer.cmd.usage(System.err);
      printExtraUsageExamples();
      System.exit(9);
    } catch (picocli.CommandLine.ExecutionException e) {
      System.err.println("Error found during execution!");
      System.err.println(Const.getStackTracker(e));
      System.exit(1);
    } catch (Exception e) {
      System.err.println("General error found, something went horribly wrong!");
      System.err.println(Const.getStackTracker(e));
      System.exit(2);
    }
  }

  /**
   * After mixins have run, log the project/environment identity the servlets will resolve against.
   * A project name without PROJECT_HOME means enablement did not land on this variable space, and
   * {@code /hop/execPipeline?pipeline=${PROJECT_HOME}/...} would fail. See issue #8284.
   */
  void logEnabledProjectVariables() throws HopException {
    if (variables == null || log == null) {
      return;
    }
    String projectName = variables.getVariable("HOP_PROJECT_NAME");
    String environmentName = variables.getVariable("HOP_ENVIRONMENT_NAME");
    String projectHome = variables.getVariable("PROJECT_HOME");
    String metadataFolder = variables.getVariable(Const.HOP_METADATA_FOLDER);
    log.logBasic(
        "Hop Server variables: HOP_PROJECT_NAME="
            + Const.NVL(projectName, "")
            + ", HOP_ENVIRONMENT_NAME="
            + Const.NVL(environmentName, "")
            + ", PROJECT_HOME="
            + Const.NVL(projectHome, "")
            + ", HOP_METADATA_FOLDER="
            + Const.NVL(metadataFolder, ""));
    if (StringUtils.isNotEmpty(projectName) && StringUtils.isEmpty(projectHome)) {
      throw new HopException(
          "Project '"
              + projectName
              + "' is enabled but PROJECT_HOME is not set. Pipelines and workflows cannot resolve ${PROJECT_HOME}.");
    }
  }

  private void addMetadataFolderProvider() {
    // Do we need to add one more provider for the metadata map?
    String metadataFolder = config.getMetadataFolder();
    if (StringUtils.isNotEmpty(metadataFolder)) {
      // Get the metadata from the specified metadata folder...
      //
      metadataProvider
          .getProviders()
          .add(new JsonMetadataProvider(Encr.getEncoder(), metadataFolder, variables));
    }
  }

  private static void printExtraUsageExamples() {
    System.err.println();
    System.err.println(
        BaseMessages.getString(PKG, CONST_USAGE_EXAMPLE) + ": hop-server.sh 0.0.0.0 8080");
    System.err.println(
        BaseMessages.getString(PKG, CONST_USAGE_EXAMPLE)
            + ": hop-server.sh 192.168.1.221 8081 8082");
    System.err.println();
    System.err.println(
        BaseMessages.getString(PKG, CONST_USAGE_EXAMPLE)
            + ": hop-server.sh -e aura-gcp gs://apachehop/hop-server-config.xml");
  }
}
