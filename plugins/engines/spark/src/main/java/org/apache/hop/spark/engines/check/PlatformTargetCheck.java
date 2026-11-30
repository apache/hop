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

package org.apache.hop.spark.engines.check;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.cluster.SparkClusterTarget;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.spark.engines.SparkClusterType;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.submit.SparkClusterRun;

/**
 * Fabric: the settings of the platform are complete, and its plugin reaches the platform and lists
 * the staging folder with them. Nothing runs on the platform.
 */
public class PlatformTargetCheck extends BaseSparkConfigurationCheck {

  public static final String ID = "PlatformTarget";

  public PlatformTargetCheck() {
    super(ID);
  }

  @Override
  public boolean appliesTo(SparkCheckContext context) {
    return context.getClusterType() == SparkClusterType.FABRIC;
  }

  @Override
  public List<String> getRequiredChecks() {
    return List.of(ClusterTypeCheck.ID);
  }

  @Override
  public ICheckResult run(SparkCheckContext context) {
    SparkPipelineRunConfiguration config = context.getConfiguration();
    List<String> missing = missingSettings(context, config);
    if (!missing.isEmpty()) {
      return error(
          "Not set: " + String.join(", ", missing) + ".",
          "Fill them in on the Cluster tab: Hop submits the run with them and uploads the fat jar"
              + " and the project package to the staging folder.");
    }
    if (context.getMetadataProvider() == null) {
      return info(
          "The settings are complete. The platform was not reached: there is no project metadata"
              + " to read the connection from.");
    }
    try {
      SparkClusterTarget target =
          SparkClusterRun.platformTarget(
              LogChannel.GENERAL, context.getVariables(), context.getMetadataProvider(), config);
      int files = target.getStagingStore().list().size();
      String where = target.getSubmitter().describe();
      target.getSubmitter().close();
      return ok(
          "The staging folder can be read ("
              + files
              + " staged files). The run goes to "
              + where
              + ".");
    } catch (Exception e) {
      return error(
          "The platform can't be reached with these settings: " + oneLine(e) + ".", hint());
    }
  }

  static List<String> missingSettings(
      SparkCheckContext context, SparkPipelineRunConfiguration config) {
    List<String> missing = new ArrayList<>();
    if (context.resolve(config.getFabricConnection()).isEmpty()) {
      missing.add("the Fabric connection");
    }
    if (context.resolve(config.getFabricWorkspace()).isEmpty()) {
      missing.add("the Fabric workspace id");
    }
    if (context.resolve(config.getFabricLakehouse()).isEmpty()) {
      missing.add("the Fabric lakehouse id");
    }
    if (context.resolve(config.getStagingFolder()).isEmpty()) {
      missing.add("the staging folder (a folder in the lakehouse files such as hop/staging)");
    }
    return missing;
  }

  private static String hint() {
    return "Check the Fabric connection (Test in the connection editor), the workspace and"
        + " lakehouse ids, and that the application or user may read and write the lakehouse"
        + " files (a Contributor role on the workspace).";
  }

  private static String oneLine(Exception e) {
    String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    return message.strip().replaceAll("\\s+", " ");
  }
}
