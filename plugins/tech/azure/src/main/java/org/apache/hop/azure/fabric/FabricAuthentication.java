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

import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/** How a Fabric connection signs in to Microsoft Entra ID. */
public enum FabricAuthentication implements IEnumHasCodeAndDescription {
  /** An application (service principal) with a client secret. */
  CLIENT_SECRET,
  /**
   * The Azure sign-in of this machine: environment variables, a managed identity, the Azure CLI or
   * the Azure Developer CLI, in that order.
   */
  AZURE_DEFAULT;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(FabricAuthentication.class, "FabricAuthentication." + name());
  }
}
