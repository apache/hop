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

package org.apache.hop.lineage.xp;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.LineageEngineTransforms;
import org.apache.hop.lineage.LineageRunLifecycleEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;

@ExtensionPoint(
    id = "LineageHubPipelineCompletedXp",
    extensionPointId = "PipelineCompleted",
    description =
        "Emits lineage RUN_LIFECYCLE FINISHED or FAILED at pipeline completion and flushes the lineage hub")
public class LineageHubPipelineCompletedXp
    implements IExtensionPoint<IPipelineEngine<PipelineMeta>> {
  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, IPipelineEngine<PipelineMeta> pipeline)
      throws HopException {
    if (pipeline == null) {
      return;
    }
    boolean enabled;
    try {
      enabled = LineageSinkRoutes.isEnabled(pipeline);
      final var lifecycle = enabled && LineageSinkRoutes.retainsLifecycle(pipeline);
      boolean failed = lifecycle && LineageRunLifecycleEmitter.pipelineFailed(pipeline);
      // The transforms an engine ran elsewhere (Beam, Spark) end before their run. Clear their
      // state even if the run no longer reports lineage.
      LineageEngineTransforms.finished(pipeline, failed);
      if (lifecycle) {
        RunLifecyclePhase phase = failed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED;
        LineageRunLifecycleEmitter.emitPipeline(pipeline, phase, null);
      }
    } finally {
      // Unit-test lineage can hold sinks even when normal run lineage is suppressed.
      LineageSinkRoutes.release(pipeline);
    }
    // A top-level run waits for delivery. A nested run only waits once the queue fills up: that
    // keeps a run per row from dropping events, without a full drain after every row.
    if (!enabled) {
      return;
    }
    if (LineageRunLifecycleEmitter.isTopLevel(pipeline)) {
      LineageHub.getInstance().flushQuietly();
    } else {
      LineageHub.getInstance().flushIfBacklogged();
    }
  }
}
