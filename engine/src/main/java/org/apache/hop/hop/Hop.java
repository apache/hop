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

package org.apache.hop.hop;

import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.ConfigPluginType;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.JarCache;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.hop.plugin.HopCommandPluginType;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.HopMetadataUtil;
import org.apache.hop.metadata.util.SharedMetadata;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;

@Getter
@Setter
@Command(
    name = "hop",
    mixinStandardHelpOptions = true,
    versionProvider = HopVersionProvider.class,
    subcommands = {CommandLine.HelpCommand.class})
public class Hop {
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
      names = {"--dev-debug"},
      description = "Allow a Hop developer to debug remotely")
  private boolean devDebug;

  @CommandLine.Option(
      names = {"--dev-debug-wait"},
      description =
          "Allow a Hop developer to debug remotely. The script will wait until a debugging session is set up.")
  private boolean devDebugWait;

  private CommandLine cmd;
  private IVariables variables;
  private MultiMetadataProvider metadataProvider;

  public Hop() {
    // Nothing yet
  }

  public static void main(String[] args) throws Exception {
    System.exit(execute(args));
  }

  /**
   * Runs a hop command, as {@link #main(String[])} does, but returns the exit code instead of
   * ending the JVM. For launchers that run Hop inside another process, such as the Airflow
   * launcher.
   *
   * @param args the arguments of the hop command line, for example {@code run -f x.hwf}
   * @return the exit code of the command
   */
  public static int execute(String[] args) throws Exception {
    // What Hop writes to stdout while it starts waits until the command is known: a command that
    // uses stdout for its own data gets it on stderr.
    StartupConsole startupConsole = StartupConsole.hold();
    try {
      return execute(args, startupConsole);
    } finally {
      startupConsole.end();
    }
  }

  private static int execute(String[] args, StartupConsole startupConsole) throws Exception {
    HopEnvironment.startLoggingBackend(args);

    Hop hop = new Hop();

    hop.cmd = new CommandLine(hop);

    KeyValueOptions.parseBeforeStartup(new CommandLine(hop), args);

    // We want to apply system properties before we boot up Hop, the plugins, and everything
    // associated.
    // There are variables which affect the location of plugins, libraries, and so on.
    //
    // Apply the system properties to the JVM
    //
    hop.applySystemProperties();
    hop.activateInMemoryFromArgs(args);

    // Initialize the Hop environment: load plugins and more
    //
    HopEnvironment.init();

    // Picks up the system settings in the variables
    //
    hop.variables = Variables.getADefaultVariableSpace();

    // Initialize the logging backend
    //
    HopLogStore.init();

    // Clear the jar file cache so that we don't waste memory...
    //
    JarCache.getInstance().clear();

    // Shared configuration metadata is loaded before any project, so a project home on a named
    // VFS scheme can be opened with the connections defined there.
    //
    SharedMetadata.install(hop.variables);

    // Set up the metadata to use
    //
    hop.metadataProvider = HopMetadataUtil.getStandardHopMetadataProvider(hop.variables);
    HopMetadataInstance.setMetadataProvider(hop.metadataProvider);

    // Add mixin plugins with the ROOT category (e.g. project locations, environments, in-memory)
    //
    addMixinPlugins(hop.cmd, ConfigPlugin.CATEGORY_ROOT);

    // Look in the plugin registry for @HopCommand plugins.
    // Instantiate and initialize each of them.
    //
    PluginRegistry registry = PluginRegistry.getInstance();
    List<IPlugin> plugins = registry.getPlugins(HopCommandPluginType.class);
    for (IPlugin plugin : plugins) {
      IHopCommand subCommand = (IHopCommand) registry.loadClass(plugin);
      CommandLine subCmd = new CommandLine(subCommand);
      hop.cmd.addSubcommand(plugin.getIds()[0], subCmd);

      subCommand.initialize(subCmd, hop.variables, hop.metadataProvider);
    }

    // Finally we're ready to parse the command line arguments.
    //
    CommandLine.ParseResult parseResult = hop.cmd.parseArgs(args);
    startupConsole.release(isStdoutReserved(parseResult));

    if (CommandLine.printHelpIfRequested(parseResult)) {
      return 1;
    }

    // Process options on root command mixins before executing subcommands
    //
    for (Object mixin : hop.cmd.getMixins().values()) {
      if (mixin instanceof IConfigOptions configOptions) {
        configOptions.handleOption(LogChannel.GENERAL, null, hop.variables);
      }
    }

    // Root mixins (for example --project-locations) may have replaced the metadata provider on
    // HopMetadataInstance. Subcommands were initialized with the original provider, so copy the
    // current one onto the selected command.
    //
    MultiMetadataProvider currentMetadata = HopMetadataInstance.getMetadataProvider();
    if (currentMetadata != null) {
      hop.setMetadataProvider(currentMetadata);
      applyMetadataProviderToParsedCommand(parseResult, currentMetadata);
    }

    return hop.cmd.execute(args);
  }

  /**
   * Apply a metadata provider to the user object of the last parsed subcommand, when it holds one.
   *
   * @param parseResult picocli parse result
   * @param metadataProvider provider to set
   */
  public static void applyMetadataProviderToParsedCommand(
      CommandLine.ParseResult parseResult, MultiMetadataProvider metadataProvider) {
    if (parseResult == null || metadataProvider == null) {
      return;
    }
    CommandLine.ParseResult current = parseResult;
    while (current.hasSubcommand()) {
      current = current.subcommand();
    }
    Object userObject = current.commandSpec().userObject();
    if (userObject instanceof IHasHopMetadataProvider hasProvider) {
      hasProvider.setMetadataProvider(metadataProvider);
    }
  }

  /**
   * Mixins are not loaded yet, so scan the raw arguments for in-memory flags before {@link
   * HopEnvironment#init()} can write hop-config.json.
   */
  void activateInMemoryFromArgs(String[] args) {
    if (args == null) {
      return;
    }
    for (String arg : args) {
      if (arg == null) {
        continue;
      }
      if (arg.equals("-ime")
          || arg.equals("--in-memory")
          || arg.equals("-pl")
          || arg.startsWith("-pl=")
          || arg.equals("--project-locations")
          || arg.startsWith("--project-locations=")
          || arg.equals("--environments")
          || arg.startsWith("--environments=")) {
        System.setProperty(Const.HOP_CONFIG_IN_MEMORY, "Y");
        return;
      }
    }
  }

  public void applySystemProperties() {
    KeyValueOptions.applySystemProperties(systemProperties, systemPropertiesSeparator);
  }

  public static void addMixinPlugins(CommandLine cmd, String category) throws HopPluginException {
    // Add configuration plugins for the given category (root, run, gui, search, ...).
    // The 'projects' plugin for example configures things like the project metadata provider.
    //
    List<IPlugin> configPlugins = PluginRegistry.getInstance().getPlugins(ConfigPluginType.class);
    for (IPlugin configPlugin : configPlugins) {
      // Load only the plugins of the "run" category
      if (category.equals(configPlugin.getCategory())) {
        // One plugin that can't be loaded or mixed in must not take the whole command line down.
        // Skip it: its options are unavailable, every other plugin keeps working.
        //
        try {
          IConfigOptions configOptions =
              PluginRegistry.getInstance().loadClass(configPlugin, IConfigOptions.class);
          addMixin(cmd, configPlugin.getIds()[0], configOptions);
        } catch (Exception | LinkageError e) {
          LogChannel.GENERAL.logError(
              "Configuration plugin '"
                  + configPlugin.getIds()[0]
                  + "' is skipped, its command line options are not available: "
                  + e.getMessage(),
              e);
        }
      }
    }
  }

  /**
   * Picocli registers a mixin before it adds the mixin's options, so an option name that is already
   * taken would leave a half-added mixin behind. Check the names first, then add.
   */
  /** Whether the command the command line chose uses stdout for its own data. */
  static boolean isStdoutReserved(CommandLine.ParseResult parseResult) {
    CommandLine.ParseResult subcommand = parseResult.subcommand();
    return subcommand != null
        && subcommand.commandSpec().userObject() instanceof IHopCommand command
        && command.isStdoutReserved();
  }

  private static void addMixin(CommandLine cmd, String name, IConfigOptions configOptions)
      throws HopPluginException {
    CommandSpec mixin = CommandSpec.forAnnotatedObject(configOptions, cmd.getFactory());
    Map<String, OptionSpec> existingOptions = cmd.getCommandSpec().optionsMap();
    for (OptionSpec option : mixin.options()) {
      for (String optionName : option.names()) {
        if (existingOptions.containsKey(optionName)) {
          throw new HopPluginException(
              "option '" + optionName + "' is already declared by another plugin or the command");
        }
      }
    }
    cmd.getCommandSpec().addMixin(name, mixin);
  }
}
