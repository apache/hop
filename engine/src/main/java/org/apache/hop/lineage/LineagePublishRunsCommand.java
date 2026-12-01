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

package org.apache.hop.lineage;

import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;

/**
 * {@code hop lineage-publish-runs}: publishes the runs an execution information location recorded
 * to a lineage sink. See {@link LineageRunPublisher}.
 */
@Getter
@Setter
@CommandLine.Command(
    mixinStandardHelpOptions = true,
    name = "lineage-publish-runs",
    description = "Publish the runs an execution information location recorded to a lineage sink")
@HopCommand(
    id = "lineage-publish-runs",
    description = "Publish the runs an execution information location recorded to a lineage sink")
@SuppressWarnings("java:S1147") // command line tool: the exit code is its answer
public class LineagePublishRunsCommand implements Runnable, IHopCommand, IHasHopMetadataProvider {

  @CommandLine.Option(
      names = {"-l", "--location"},
      required = true,
      description = "The execution information location to read the runs from")
  private String locationName;

  @CommandLine.Option(
      names = {"-s", "--sink"},
      required = true,
      description = "The lineage sink to publish to")
  private String sinkName;

  @CommandLine.Option(
      names = {"-p", "--period"},
      description =
          "Only the runs that ended in this last period: ${COMPLETION-CANDIDATES}. NONE"
              + " publishes every run the location has. The default is ONE_DAY.")
  private LastPeriod period = LastPeriod.ONE_DAY;

  @CommandLine.Option(
      names = {"-n", "--name"},
      description =
          "Only the pipelines and workflows whose name contains this text, ignoring case, each"
              + " with the runs it started")
  private String nameFilter;

  private CommandLine cmd;
  private IVariables variables;
  private MultiMetadataProvider metadataProvider;
  private ILogChannel log;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.log = new LogChannel("LineagePublishRuns");
    // The project and environment options (-j, -e), as hop doc has them
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_DOC);
  }

  @Override
  public void run() {
    try {
      for (Map.Entry<String, Object> mixin : cmd.getMixins().entrySet()) {
        if (mixin.getValue() instanceof IConfigOptions options) {
          options.handleOption(log, this, variables);
        }
      }
      LineageRunPublisher.Result result =
          new LineageRunPublisher(variables, metadataProvider, log)
              .publish(locationName, sinkName, period, nameFilter);
      log.logBasic(
          LineageRunPublisher.describe(
              result, "lineage sink '" + variables.resolve(sinkName) + "'"));
      if (!result.isSuccess()) {
        System.exit(1);
      }
    } catch (Exception e) {
      log.logError("Unable to publish the runs", e);
      System.exit(1);
    }
  }
}
