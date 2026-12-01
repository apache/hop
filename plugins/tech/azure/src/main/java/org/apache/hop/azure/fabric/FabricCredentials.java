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
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;

/** The Microsoft Entra ID credential of a Fabric connection. */
final class FabricCredentials {

  /** The scope of the Fabric REST API, the Livy API included. */
  static final String API_SCOPE = "https://api.fabric.microsoft.com/.default";

  /** The scope of OneLake, which speaks the ADLS Gen2 (Azure Storage) API. */
  static final String STORAGE_SCOPE = "https://storage.azure.com/.default";

  private FabricCredentials() {}

  static TokenCredential credential(FabricConnection connection, IVariables variables)
      throws HopException {
    String tenant = StringUtils.trimToEmpty(variables.resolve(connection.getTenantId()));
    String clientId = StringUtils.trimToEmpty(variables.resolve(connection.getClientId()));
    if (connection.getAuthentication() == FabricAuthentication.AZURE_DEFAULT) {
      DefaultAzureCredentialBuilder builder = new DefaultAzureCredentialBuilder();
      if (!tenant.isEmpty()) {
        builder.tenantId(tenant);
      }
      if (!clientId.isEmpty()) {
        // A user-assigned managed identity
        builder.managedIdentityClientId(clientId);
      }
      return builder.build();
    }
    String secret = StringUtils.trimToEmpty(variables.resolve(connection.getClientSecret()));
    List<String> missing = new ArrayList<>();
    if (tenant.isEmpty()) {
      missing.add("the tenant id");
    }
    if (clientId.isEmpty()) {
      missing.add("the client id");
    }
    if (secret.isEmpty()) {
      missing.add("the client secret");
    }
    if (!missing.isEmpty()) {
      throw new HopException(
          "Fabric connection '"
              + connection.getName()
              + "' signs in with a client secret and needs "
              + String.join(", ", missing)
              + ".");
    }
    return new ClientSecretCredentialBuilder()
        .tenantId(tenant)
        .clientId(clientId)
        .clientSecret(secret)
        .build();
  }
}
