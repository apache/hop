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

package org.apache.hop.telemetry;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.workflow.WorkflowExecutionExtension;

/** Starts the span for an action execution at {@code WorkflowActionExecutionStarting}. */
@ExtensionPoint(
    id = "OtelActionStart",
    extensionPointId = "WorkflowActionExecutionStarting",
    description = "Starts the span for an action execution")
public class OtelActionStart implements IExtensionPoint<WorkflowExecutionExtension> {

  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, WorkflowExecutionExtension extension)
      throws HopException {
    if (extension == null || extension.workflow == null || extension.actionMeta == null) {
      return;
    }
    if (extension.actionLogChannelId == null) {
      return;
    }
    org.apache.hop.core.variables.IVariables vars =
        extension.workflow instanceof org.apache.hop.core.variables.IVariables v ? v : null;
    OtelRuntime.get()
        .startAction(
            new OtelRuntime.WorkflowExecutionPayload(
                extension.workflow,
                vars,
                extension.actionLogChannelId,
                extension.actionMeta.getName()));
  }
}
