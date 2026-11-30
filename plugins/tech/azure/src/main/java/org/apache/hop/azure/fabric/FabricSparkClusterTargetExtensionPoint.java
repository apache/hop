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

package org.apache.hop.azure.fabric;

import com.azure.core.credential.TokenCredential;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.cluster.SparkClusterTarget;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;

/**
 * The submitter and staging store of the native Spark engine's Fabric cluster type: Livy batch jobs
 * on the Spark of a lakehouse, with the fat jar and the project package staged in its files.
 */
@ExtensionPoint(
    id = "FabricSparkClusterTarget",
    extensionPointId = "SparkClusterTarget",
    description = "Runs native Spark pipelines on the Spark of a Microsoft Fabric lakehouse")
public class FabricSparkClusterTargetExtensionPoint implements IExtensionPoint<SparkClusterTarget> {

  public static final String CLUSTER_TYPE = "FABRIC";

  /** Makes the clients of a run: they differ in a test. */
  interface Clients {
    FabricApi api(TokenCredential credential, String workspace, String lakehouse);

    OneLakeFiles files(TokenCredential credential, String workspace);

    TokenCredential credential(FabricConnection connection, IVariables variables)
        throws HopException;
  }

  private static final Clients SDK_CLIENTS =
      new Clients() {
        @Override
        public FabricApi api(TokenCredential credential, String workspace, String lakehouse) {
          return new HttpFabricApi(credential, workspace, lakehouse);
        }

        @Override
        public OneLakeFiles files(TokenCredential credential, String workspace) {
          return new SdkOneLakeFiles(credential, workspace);
        }

        @Override
        public TokenCredential credential(FabricConnection connection, IVariables variables)
            throws HopException {
          return FabricCredentials.credential(connection, variables);
        }
      };

  private final Clients clients;

  public FabricSparkClusterTargetExtensionPoint() {
    this(SDK_CLIENTS);
  }

  FabricSparkClusterTargetExtensionPoint(Clients clients) {
    this.clients = clients;
  }

  @Override
  public void callExtensionPoint(ILogChannel log, IVariables variables, SparkClusterTarget target)
      throws HopException {
    if (!CLUSTER_TYPE.equals(target.getClusterType())) {
      return;
    }
    String connectionName = target.getSetting(SparkClusterTarget.SETTING_CONNECTION).trim();
    String workspace = target.getSetting(SparkClusterTarget.SETTING_WORKSPACE).trim();
    String lakehouse = target.getSetting(SparkClusterTarget.SETTING_LAKEHOUSE).trim();
    String folder = target.getSetting(SparkClusterTarget.SETTING_STAGING_FOLDER).trim();
    List<String> missing = new ArrayList<>();
    if (connectionName.isEmpty()) {
      missing.add("the Fabric connection");
    }
    if (workspace.isEmpty()) {
      missing.add("the workspace id");
    }
    if (lakehouse.isEmpty()) {
      missing.add("the lakehouse id");
    }
    if (folder.isEmpty()) {
      missing.add("the staging folder (a folder in the lakehouse files such as hop/staging)");
    }
    if (!missing.isEmpty()) {
      throw new HopException(
          "A Fabric run needs "
              + String.join(", ", missing)
              + ": set it in the Spark run configuration.");
    }
    if (target.getMetadataProvider() == null) {
      throw new HopException(
          "A Fabric run reads Fabric connection '"
              + connectionName
              + "' from the project metadata, and there is none.");
    }
    FabricConnection connection =
        target.getMetadataProvider().getSerializer(FabricConnection.class).load(connectionName);
    if (connection == null) {
      throw new HopException("Fabric connection '" + connectionName + "' does not exist.");
    }
    String workspaceFolder = OneLakeStagingStore.workspaceFolder(folder, workspace, lakehouse);
    TokenCredential credential = clients.credential(connection, variables);
    target.setStagingStore(
        new OneLakeStagingStore(clients.files(credential, workspace), workspace, workspaceFolder));
    target.setSubmitter(
        new FabricRunSubmitter(
            clients.api(credential, workspace, lakehouse),
            "Fabric lakehouse " + lakehouse + " in workspace " + workspace));
  }
}
