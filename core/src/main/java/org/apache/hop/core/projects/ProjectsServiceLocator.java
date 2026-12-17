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

package org.apache.hop.core.projects;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;

/** Finds the {@link IProjectsService} that the projects plugin provides. */
public final class ProjectsServiceLocator {

  private ProjectsServiceLocator() {}

  /** The payload of {@link HopExtensionPoint#HopProjectsService}: a listener sets the service. */
  @Getter
  @Setter
  public static class Request {
    private IProjectsService service;
  }

  /**
   * @return the projects service, or {@code null} when the projects plugin is not installed
   */
  public static IProjectsService find(ILogChannel log, IVariables variables) throws HopException {
    Request request = new Request();
    ExtensionPointHandler.callExtensionPoint(
        log, variables, HopExtensionPoint.HopProjectsService.id, request);
    return request.getService();
  }
}
