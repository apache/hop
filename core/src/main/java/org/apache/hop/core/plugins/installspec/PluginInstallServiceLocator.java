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

package org.apache.hop.core.plugins.installspec;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;

/** Finds the {@link IPluginInstallService} that the marketplace provides. */
public final class PluginInstallServiceLocator {

  private PluginInstallServiceLocator() {}

  /** The payload of {@link HopExtensionPoint#HopPluginInstallService}. */
  @Getter
  @Setter
  public static class Request {
    private IPluginInstallService service;
  }

  /**
   * @return the plugin install service, or {@code null} when the marketplace is not installed
   */
  public static IPluginInstallService find(ILogChannel log, IVariables variables)
      throws HopException {
    Request request = new Request();
    ExtensionPointHandler.callExtensionPoint(
        log, variables, HopExtensionPoint.HopPluginInstallService.id, request);
    return request.getService();
  }
}
