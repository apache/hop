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

import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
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
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * {@code hop mcp}: create the knowledge store of an MCP configuration, and harvest the Hop
 * installation and the enabled project into it.
 */
@Getter
@Setter
@Command(
    name = "mcp",
    mixinStandardHelpOptions = true,
    versionProvider = HopVersionProvider.class,
    description =
        "Fill the knowledge store of an MCP configuration. 'init' creates the store, 'harvest'"
            + " writes what changed in the Hop installation and the project chosen with -j or -e.")
@HopCommand(id = "mcp", description = "Harvest Hop and a project into an MCP knowledge store")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class McpCommand implements Callable<Integer>, IHopCommand, IHasHopMetadataProvider {

  public static final String ACTION_INIT = "init";
  public static final String ACTION_HARVEST = "harvest";

  @Parameters(index = "0", paramLabel = "<action>", description = "init or harvest")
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

  @Override
  public Integer call() {
    ILogChannel log = new LogChannel("hop-mcp");
    try {
      if (!ACTION_INIT.equals(action) && !ACTION_HARVEST.equals(action)) {
        System.err.println("Unknown action '" + action + "': use init or harvest");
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
    } catch (Exception e) {
      log.logError("hop mcp " + StringUtils.defaultString(action) + " failed", e);
      return 1;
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
