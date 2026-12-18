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

package org.apache.hop.mcp.harvest;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.McpKnowledgeStorePluginType;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * Harvests the runtime and project layers into a knowledge store. Only what changed is written: a
 * source whose content hash the store already has is skipped, and a source that is gone is removed.
 */
public class McpHarvester {
  public static final String VARIABLE_PROJECT_HOME = "PROJECT_HOME";
  public static final String VARIABLE_PARENT_PROJECT_NAME = "PARENT_PROJECT_NAME";
  public static final String VARIABLE_PROJECT_NAME = "HOP_PROJECT_NAME";
  public static final String VARIABLE_ENVIRONMENT_NAME = "HOP_ENVIRONMENT_NAME";

  private final ILogChannel log;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;

  /** What a harvest did, in numbers of sources. */
  public record Result(int added, int updated, int unchanged, int removed) {
    public int written() {
      return added + updated + removed;
    }
  }

  public McpHarvester(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider) {
    this.log = log;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
  }

  /** Create the knowledge store of the configuration, when it isn't there yet. */
  public void initialize(McpConfiguration configuration) throws HopException {
    try (IMcpKnowledgeStoreConnection connection = connect(configuration)) {
      connection.initialize();
    }
  }

  /**
   * Harvest what the configuration asks for into its knowledge store.
   *
   * @param configuration the MCP configuration
   * @return what changed in the store
   * @throws HopException when the store can't be written, or there is no project to harvest
   */
  public Result harvest(McpConfiguration configuration) throws HopException {
    Pattern excluded = excludedFiles(configuration);
    String project = null;
    String projectHome = null;
    if (configuration.isHarvestingProject()) {
      project = variables.getVariable(VARIABLE_PROJECT_NAME);
      projectHome = variables.getVariable(VARIABLE_PROJECT_HOME);
      if (StringUtils.isEmpty(project) || StringUtils.isEmpty(projectHome)) {
        throw new HopException(
            "MCP configuration '"
                + configuration.getName()
                + "' harvests a project, and no project is enabled. Choose one with -j or -e.");
      }
    }

    int[] counts = new int[4];
    try (IMcpKnowledgeStoreConnection connection = connect(configuration)) {
      connection.initialize();
      if (configuration.isHarvestingRuntime()) {
        List<HarvestSource> sources = new RuntimeHarvester(PluginRegistry.getInstance()).harvest();
        write(connection, McpIds.RUNTIME_PREFIX, sources, counts);
      }
      if (configuration.isHarvestingProject()) {
        List<HarvestSource> sources =
            new ProjectHarvester(log, variables, metadataProvider, excluded)
                .harvest(
                    project,
                    projectHome,
                    StringUtils.trimToNull(variables.getVariable(VARIABLE_PARENT_PROJECT_NAME)),
                    StringUtils.trimToNull(variables.getVariable(VARIABLE_ENVIRONMENT_NAME)));
        write(connection, McpIds.projectPrefix(project), sources, counts);
      }
    }
    return new Result(counts[0], counts[1], counts[2], counts[3]);
  }

  /**
   * Write the sources under one prefix: new and changed ones, and remove the ones with that prefix
   * that were not harvested this time.
   */
  private void write(
      IMcpKnowledgeStoreConnection connection,
      String prefix,
      List<HarvestSource> sources,
      int[] counts)
      throws HopException {
    Map<String, String> known = connection.getSourceHashes(prefix);
    Set<String> harvested = new HashSet<>();
    for (HarvestSource source : sources) {
      if (!harvested.add(source.sourceId())) {
        log.logError("Source '" + source.sourceId() + "' was harvested twice, keeping the first");
        continue;
      }
      String knownHash = known.get(source.sourceId());
      if (knownHash == null) {
        connection.replaceSource(source);
        counts[0]++;
      } else if (!knownHash.equals(source.contentHash())) {
        connection.replaceSource(source);
        counts[1]++;
      } else {
        counts[2]++;
      }
    }
    for (String sourceId : known.keySet()) {
      if (!harvested.contains(sourceId)) {
        connection.deleteSource(sourceId);
        counts[3]++;
      }
    }
  }

  private IMcpKnowledgeStoreConnection connect(McpConfiguration configuration) throws HopException {
    McpKnowledgeStorePluginType.registerWithHop();
    String storeName = variables.resolve(configuration.getKnowledgeStore());
    McpKnowledgeStoreMeta storeMeta = McpKnowledgeStoreMeta.load(metadataProvider, storeName);
    if (storeMeta == null) {
      throw new HopException(
          "MCP configuration '"
              + configuration.getName()
              + "' refers to knowledge store '"
              + Const.NVL(storeName, "")
              + "', which doesn't exist");
    }
    return storeMeta.connect(log, variables, metadataProvider);
  }

  private Pattern excludedFiles(McpConfiguration configuration) throws HopException {
    String expression = configuration.getExcludedFiles();
    if (StringUtils.isBlank(expression)) {
      return null;
    }
    try {
      return Pattern.compile(variables.resolve(expression));
    } catch (PatternSyntaxException e) {
      throw new HopException(
          "The excluded files of MCP configuration '"
              + configuration.getName()
              + "' are not a valid regular expression",
          e);
    }
  }
}
