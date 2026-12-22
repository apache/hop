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

package org.apache.hop.pipeline.transforms.blockuntiltransformsfinish;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Block all incoming rows until defined transforms finish processing rows. */
public class BlockUntilTransformsFinish
    extends BaseTransform<BlockUntilTransformsFinishMeta, BlockUntilTransformsFinishData> {

  private static final Class<?> PKG = BlockUntilTransformsFinishMeta.class;

  public BlockUntilTransformsFinish(
      TransformMeta transformMeta,
      BlockUntilTransformsFinishMeta meta,
      BlockUntilTransformsFinishData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.transform.wait.target_count",
                (long)
                    (meta.getBlockingTransforms() == null
                        ? 0
                        : meta.getBlockingTransforms().size())));
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {

    if (first) {
      first = false;
      if (meta.getBlockingTransforms().isEmpty()) {
        throw new HopException(
            BaseMessages.getString(PKG, "BlockUntilTransformsFinish.Error.NotTransforms"));
      }

      // Get target transformnames
      String[] targetTransforms = getPipelineMeta().getNextTransformNames(getTransformMeta());

      data.componentMap.clear();

      for (int i = 0; i < meta.getBlockingTransforms().size(); i++) {
        BlockingTransform blockingTransform = meta.getBlockingTransforms().get(i);
        // We can not get metrics from current transform
        if (blockingTransform.getName().equals(getTransformName())) {
          throw new HopException(
              "You can not wait for transform [" + blockingTransform.getName() + "] to finish!");
        }
        if (targetTransforms != null) {
          // We can not get metrics from the target transforms
          for (String targetTransform : targetTransforms) {
            if (blockingTransform.getName().equals(targetTransform)) {
              throw new HopException(
                  "You can not get metrics for the target transform [" + targetTransform + "]!");
            }
          }
        }

        int copyNr = Const.toInt(blockingTransform.getCopyNr(), 0);
        IEngineComponent component =
            getDispatcher().findComponent(blockingTransform.getName(), copyNr);
        if (component == null) {
          throw new HopException(
              "Error finding transform ["
                  + blockingTransform.getName()
                  + "] nr copy="
                  + copyNr
                  + "!");
        }

        data.componentMap.put(i, component);
      }
    } // end if first

    // Wait until all specified transforms have finished!
    while (data.continueLoop && !isStopped()) {
      data.continueLoop = false;
      Iterator<Entry<Integer, IEngineComponent>> it = data.componentMap.entrySet().iterator();
      while (it.hasNext()) {
        Entry<Integer, IEngineComponent> e = it.next();
        IEngineComponent transform = e.getValue();
        // Read the status once: it can change between reads, e.g. from idle to running at
        // startup, and then none of the checks below would match (#9096).
        ComponentExecutionStatus status = transform.getStatus();
        if (status == ComponentExecutionStatus.STATUS_RUNNING
            || status == ComponentExecutionStatus.STATUS_IDLE
            || status == ComponentExecutionStatus.STATUS_INIT
            || status == ComponentExecutionStatus.STATUS_PAUSED) {
          // This transform is still running...
          data.continueLoop = true;
        } else {
          if (isBasic()) {
            logBasic("Transform " + transform.getName() + " status: " + status.getDescription());
          }
          // We have done with this transform.
          // remove it from the map
          it.remove();
          if (isDetailed()) {
            logDetailed(
                "Finished running transform ["
                    + transform.getName()
                    + "("
                    + transform.getCopyNr()
                    + ")].");
          }
        }
      }

      if (data.continueLoop) {
        Uninterruptibles.sleepUninterruptibly(20, TimeUnit.MILLISECONDS);
      }
    }

    // All transforms we are waiting for are ended
    // let's now free all incoming rows
    Object[] r = getRow();

    if (r == null) {
      // no more input to be expected...
      setOutputDone();
      return false;
    }

    putRow(getInputRowMeta(), r);

    return true;
  }
}
