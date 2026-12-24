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

package org.apache.hop.core;

import com.google.common.util.concurrent.SettableFuture;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.agent.plugin.AgentToolPluginType;
import org.apache.hop.ai.advisor.AiAdvisorPluginType;
import org.apache.hop.ai.provider.AiProviderPluginType;
import org.apache.hop.core.auth.AuthenticationConsumerPluginType;
import org.apache.hop.core.auth.AuthenticationProviderPluginType;
import org.apache.hop.core.compress.CompressionPluginType;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.config.HopResolvedSettings;
import org.apache.hop.core.config.plugin.ConfigPluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.notifications.NotificationProviderPluginType;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.HopServerPluginType;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.JarCache;
import org.apache.hop.core.plugins.PartitionerPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformEngineSupportPluginType;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.VariableRegistry;
import org.apache.hop.core.variables.VariableScope;
import org.apache.hop.datacatalog.plugin.DataCatalogPluginType;
import org.apache.hop.datastream.plugin.DataStreamPluginType;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPluginType;
import org.apache.hop.execution.sampler.ExecutionDataSamplerPluginType;
import org.apache.hop.hop.plugin.HopCommandPluginType;
import org.apache.hop.i18n.RegionalSettings;
import org.apache.hop.imp.ImportPluginType;
import org.apache.hop.lineage.hub.LineageHubBootstrap;
import org.apache.hop.lineage.plugin.LineageSinkPluginType;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.pipeline.engine.PipelineEnginePluginType;
import org.apache.hop.pipeline.transform.RowDistributionPluginType;
import org.apache.hop.workflow.engine.WorkflowEnginePluginType;

/**
 * The HopEnvironment class contains settings and properties for all of Hop. Initialization of the
 * environment is done by calling the init() method, which reads in properties file(s), registers
 * plugins, etc. Initialization should be performed once at application startup; for example,
 * HopUi's main() method calls HopEnvironment.init() in order to prepare the environment for usage
 * by HopUi.
 */
public class HopEnvironment {

  private static final Class<?> PKG = Const.class;

  /** Indicates whether the Hop environment has been initialized. */
  private static AtomicReference<SettableFuture<Boolean>> initialized = new AtomicReference<>(null);

  /**
   * Set on the thread that is executing {@link #init(List)} until that call completes. Nested
   * {@code init()} / {@link #isInitialized()} from {@code HopEnvironmentAfterInit} (or anything it
   * invokes) must not wait on {@code initialized}'s future: that future is only completed after
   * AfterInit returns, so waiting deadlocks the same thread.
   */
  private static final ThreadLocal<Boolean> initializing = new ThreadLocal<>();

  /** Starts Log4j2 while the plugins are registered, see {@link #startLoggingBackend()}. */
  private static final AtomicReference<Thread> loggingBackendStart = new AtomicReference<>();

  /**
   * Initializes the Hop environment. This method performs the following operations:
   *
   * <p>- Creates a Hop "home" directory if it does not already exist - Reads in the hop.properties
   * file - Initializes the logging back-end - Sets the console log level to debug - If specified by
   * parameter, configures - Initializes the Lifecycle listeners
   *
   * @throws HopException Any errors that occur during initialization will throw a HopException.
   */
  /**
   * Initializes Hop in a JVM that runs pipeline work for an engine: a Beam worker, a Spark
   * executor, or a driver started on a cluster. Like {@link #init()}, then it drops the plugin scan
   * caches.
   *
   * <p>Such a JVM finds its plugins in the annotation index of one fat jar, and {@link JarCache}
   * would keep that index (every class of the jar) in memory for the life of the JVM. Hop GUI,
   * hop-run and Hop Server clear the cache after their start-up for the same reason.
   *
   * @throws HopException Any errors that occur during initialization will throw a HopException.
   */
  public static void initForWorker() throws HopException {
    init();
    JarCache.getInstance().clear();
  }

  public static void init() throws HopException {
    if (initialized.get() == null) {
      // Building the plugin types below already reads the Hop configuration, and with it the
      // logging back end starts
      startLoggingBackend();
    }
    init(getStandardPluginTypes());
  }

  public static List<IPluginType> getStandardPluginTypes() {
    return Arrays.asList(
        RowDistributionPluginType.getInstance(),
        TransformPluginType.getInstance(),
        TransformEngineSupportPluginType.getInstance(),
        PartitionerPluginType.getInstance(),
        ActionPluginType.getInstance(),
        HopServerPluginType.getInstance(),
        CompressionPluginType.getInstance(),
        AuthenticationProviderPluginType.getInstance(),
        AuthenticationConsumerPluginType.getInstance(),
        PipelineEnginePluginType.getInstance(),
        WorkflowEnginePluginType.getInstance(),
        ConfigPluginType.getInstance(),
        MetadataPluginType.getInstance(),
        ImportPluginType.getInstance(),
        ExecutionDataSamplerPluginType.getInstance(),
        ExecutionInfoLocationPluginType.getInstance(),
        DataCatalogPluginType.getInstance(),
        LineageSinkPluginType.getInstance(),
        HopCommandPluginType.getInstance(),
        org.apache.hop.core.naming.NamingSchemeTypePluginType.getInstance(),
        DataStreamPluginType.getInstance(),
        NotificationProviderPluginType.getInstance(),
        org.apache.hop.core.diagram.DiagramExporterPluginType.getInstance(),
        AiProviderPluginType.getInstance(),
        AiAdvisorPluginType.getInstance(),
        AgentToolPluginType.getInstance());
  }

  private static final Object ENVIRONMENT_LIFECYCLE_LOCK = new Object();
  private static HopLifecycle.Owner environmentOwner;

  public static void init(List<IPluginType> pluginTypes) throws HopException {

    final SettableFuture<Boolean> ready = SettableFuture.create();
    final HopLifecycle.Owner owner;
    synchronized (ENVIRONMENT_LIFECYCLE_LOCK) {
      if (initialized.compareAndSet(null, ready)) {
        environmentOwner = HopLifecycle.openEnvironmentOwner();
        owner = environmentOwner;
      } else {
        owner = null;
      }
    }
    if (owner != null) {
      initializing.set(true);
      // Swaps out System Properties for a thread safe version.
      // This is not that important since we're no longer using System properties
      // However, plugins might still make use of it so keep it around
      //
      System.setProperties(ConcurrentMapProperties.convertProperties(System.getProperties()));

      try {
        startLoggingBackend();

        // This creates .hop and hop.properties...
        //
        if (!HopClientEnvironment.isInitialized()) {
          HopClientEnvironment.init();
        }

        // Install the regional settings (decimal separators, currency, date formats) before any
        // conversion can happen. With the default configuration this is a no-op.
        //
        RegionalSettings.getInstance().applyHeadless();

        // Register the native types and the plugins for the various plugin types...
        //
        pluginTypes.forEach(PluginRegistry::addPluginType);
        PluginRegistry.init();

        org.apache.hop.core.diagram.DiagramExportService.getInstance()
            .registerSubjectLoader(
                new org.apache.hop.diagram.loader.PipelineDiagramSubjectLoader());
        org.apache.hop.core.diagram.DiagramExportService.getInstance()
            .registerSubjectLoader(
                new org.apache.hop.diagram.loader.WorkflowDiagramSubjectLoader());

        // Register the native variables and the variables from the various the plugins
        //
        VariableRegistry.init();

        // If the HopConfig system properties is empty, initialize with the variables...
        // or if new variables are added
        //
        HopConfig hopConfig = HopConfig.getInstance();
        final var variableRegistry = VariableRegistry.getInstance();
        for (DescribedVariable describedVariable :
            variableRegistry.getDescribedVariables(
                VariableScope.APPLICATION, VariableScope.ENGINE)) {
          DescribedVariable variable = hopConfig.findDescribedVariable(describedVariable.getName());
          if (variable == null) {
            // Add the variable if it does not exist
            if (!variableRegistry.isInjectedVariable(describedVariable.getName())) {
              hopConfig.setDescribedVariable(new DescribedVariable(describedVariable));
            }
          } else {
            // Update the variable description
            variable.setDescription(describedVariable.getDescription());
          }
        }

        // Set the system configuration variables in System
        // Let's try very hard to not do this anywhere else!
        //
        for (DescribedVariable describedVariable : hopConfig.getDescribedVariables()) {
          if (StringUtils.isNotEmpty(describedVariable.getName())) {
            String propName = describedVariable.getName();
            // Don't override command-line system properties (e.g., -Dname=value)
            // Instance variables use layered lookup. Promoting file values to JVM properties
            // would make them indistinguishable from explicit -D overrides.
            if (!variableRegistry.isInjectedVariable(propName)) {
              HopResolvedSettings.copyConfigToSystemProperty(
                  propName, describedVariable.getValue());
            }
          }
        }

        LineageHubBootstrap.environmentReady();

        // Inform the outside world that we're ready with the init of the Hop Environment
        // Others might want to register extra plugins that perhaps were not found automatically
        //
        ExtensionPointHandler.callExtensionPoint(
            LogChannel.GENERAL,
            null,
            HopExtensionPoint.HopEnvironmentAfterInit.name(),
            PluginRegistry.getInstance());

        ready.set(true);
      } catch (Throwable t) {
        owner.close();
        ready.setException(t);
        // If it's a HopException, throw it, otherwise wrap it in a HopException
        throw ((t instanceof HopException hopException) ? hopException : new HopException(t));
      } finally {
        awaitLoggingBackend();
        initializing.remove();
      }

    } else {
      // Same thread is already inside init() (typically HopEnvironmentAfterInit). Waiting on the
      // future would deadlock: it is only completed after AfterInit returns.
      if (Boolean.TRUE.equals(initializing.get())) {
        return;
      }
      // A different thread is initializing
      final var current = initialized.get();
      // Block until environment is initialized
      try {
        current.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopException(e);
      } catch (Throwable t) {
        throw new HopException(t);
      }
    }
  }

  // The JVM exit hook that shuts the lineage hub down is registered by the hub itself, once it has
  // a worker; see LineageHub#shutdownOnExit.

  // Shutdown the Hop environment programmatically
  public static void shutdown() {
    closeEnvironmentOwner();
    LineageHubBootstrap.shutdownIfPresent();
  }

  /**
   * Checks if the Hop environment has been initialized.
   *
   * @return true if initialized, false otherwise
   */
  public static boolean isInitialized() {
    // AfterInit runs before the init future is completed. Waiting here from that thread deadlocks.
    if (Boolean.TRUE.equals(initializing.get())) {
      return true;
    }
    Future<Boolean> future = initialized.get();
    try {
      return future != null && Boolean.TRUE.equals(future.get());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (Throwable e) {
      return false;
    }
  }

  /** Loads the plugin registry. */
  public void loadPluginRegistry() {
    // Do Nothing
  }

  /** Sets the executor's user and Server information */
  public static void setExecutionInformation(IExecutor executor) {
    // Capture the executing user and server name...
    executor.setExecutingUser(System.getProperty("user.name"));
  }

  private static void closeEnvironmentOwner() {
    final HopLifecycle.Owner owner;
    synchronized (ENVIRONMENT_LIFECYCLE_LOCK) {
      owner = environmentOwner;
    }
    if (owner != null) {
      owner.close();
    }
  }

  public static void reset() {
    closeEnvironmentOwner();
    HopLifecycle.closeOwner(HopLifecycle.OWNER_HOP_CLIENT_ENVIRONMENT);
    LineageHubBootstrap.shutdownIfPresent();
    HopClientEnvironment.reset();
    initialized.set(null);
  }

  /**
   * Verbose third-party JUL loggers that are defaulted to WARNING. The JUL LogManager only holds
   * weak references to loggers: a level set on a logger nobody references is lost at the next
   * garbage collection. That is why these are kept in a static field.
   *
   * <ul>
   *   <li>org.apache.hc.client5.http.wire: raw HTTP byte dumps (#8340)
   *   <li>com.microsoft.sqlserver.jdbc: MS SQL Server driver INFO messages, such as "Discarding
   *       extra metadata which can be a result of SHOWPLAN settings", written to stderr (#7297)
   * </ul>
   */
  @SuppressWarnings("java:S3985")
  private static final List<java.util.logging.Logger> JUL_VERBOSE_LOGGERS =
      List.of(
          java.util.logging.Logger.getLogger("org.apache.hc.client5.http.wire"),
          java.util.logging.Logger.getLogger("com.microsoft.sqlserver.jdbc"));

  /**
   * Starting Log4j2 loads several hundred classes and parses its configuration, a few hundred
   * milliseconds that do not depend on the plugins. It runs in the background while they are
   * registered. Loggers handed out before it is done switch to the configured back end once it is;
   * {@link #awaitLoggingBackend()} makes sure it is done when init() returns.
   *
   * <p>A command line tool can call this before it parses its arguments, when nothing in them can
   * change the system properties the logging back end reads. init() starts it otherwise.
   */
  public static void startLoggingBackend() {
    Thread thread =
        new Thread(
            () -> {
              try {
                // The same path as the first library that logs: commons-logging, then SLF4J
                org.apache.commons.logging.LogFactory.getLog(HopEnvironment.class);
              } catch (LinkageError | Exception ignored) {
                // Logging falls back to whatever the libraries find themselves
              }
              silenceVerboseThirdPartyLoggers();
            },
            "Hop logging back end start");
    thread.setDaemon(true);
    if (loggingBackendStart.compareAndSet(null, thread)) {
      thread.start();
    }
  }

  /**
   * Starts the logging back end for a command line tool before it parses its arguments, unless the
   * arguments may set system properties: those must be applied first, as the logging back end reads
   * them.
   */
  public static void startLoggingBackend(String[] args) {
    if (!maySetSystemProperties(args)) {
      startLoggingBackend();
    }
  }

  /**
   * Whether the arguments may hold system properties: -s or --system-properties, possibly in a
   * group of short options, or an argument file that picocli expands.
   */
  static boolean maySetSystemProperties(String[] args) {
    for (String arg : args) {
      if (arg.startsWith("--system-properties")
          || arg.startsWith("@")
          || (arg.startsWith("-") && !arg.startsWith("--") && arg.indexOf('s') > 0)) {
        return true;
      }
    }
    return false;
  }

  private static void awaitLoggingBackend() {
    Thread thread = loggingBackendStart.getAndSet(null);
    if (thread != null) {
      try {
        thread.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Default verbose third-party loggers to a non-debug level to prevent dumping raw network bytes
   * or driver chatter to the console while preserving explicitly configured levels.
   */
  static void silenceVerboseThirdPartyLoggers() {
    String wireLoggerName = "org.apache.hc.client5.http.wire";

    // Silence JUL loggers which would otherwise print to stderr via the default ConsoleHandler
    for (java.util.logging.Logger julLogger : JUL_VERBOSE_LOGGERS) {
      try {
        if (julLogger.getLevel() == null) {
          julLogger.setLevel(java.util.logging.Level.WARNING);
        }
      } catch (Exception ignored) {
        // Ignore if JUL cannot be configured
      }
    }

    // Configure Log4j2 if present on the classpath, preserving any explicit configuration
    try {
      org.apache.logging.log4j.core.LoggerContext context =
          org.apache.logging.log4j.core.LoggerContext.getContext(false);
      org.apache.logging.log4j.core.config.Configuration configuration = context.getConfiguration();
      org.apache.logging.log4j.core.config.LoggerConfig loggerConfig =
          configuration.getLoggerConfig(wireLoggerName);
      boolean isExplicitlyConfigured =
          wireLoggerName.equals(loggerConfig.getName()) && loggerConfig.getExplicitLevel() != null;
      if (!isExplicitlyConfigured) {
        org.apache.logging.log4j.core.config.Configurator.setLevel(
            wireLoggerName, org.apache.logging.log4j.Level.INFO);
      }
    } catch (LinkageError | Exception ignored) {
      // Ignore if Log4j2 core is not available or configuration fails
    }
  }
}
