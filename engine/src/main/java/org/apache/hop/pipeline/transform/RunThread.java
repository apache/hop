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

package org.apache.hop.pipeline.transform;

import java.util.Date;
import java.util.List;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.Const;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.logging.Metrics;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.execution.context.ExecutionScope;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.debug.DebugController;

public class RunThread implements Runnable {

  private static final Class<?> PKG = BaseTransform.class;

  private final ITransform transform;
  private final ILogChannel log;
  private final TransformMetaDataCombi combi;

  public RunThread(TransformMetaDataCombi combi) {
    this.combi = combi;
    this.transform = combi.transform;
    this.log = transform.getLogChannel();
  }

  private DebugController debugController() {
    if (transform.getPipeline() instanceof Pipeline pipeline) {
      return pipeline.getDebugController();
    }
    return null;
  }

  @Override
  public void run() {
    try (ExecutionScope executionScope = ExecutionContexts.activate(transform.getLogChannelId())) {
      runActivated();
    }
  }

  // Safe: the stack trace goes to the local stderr only, never to a remote client.
  // The throw in the finally block is a dispose failure: it is added to the run failure with
  // addSuppressed first, so the run failure is never lost.
  @SuppressWarnings({"java:S4507", "java:S1143"})
  private void runActivated() {
    Throwable failure = null;
    List<AdaptiveRowSet> ownedInputs = List.of();
    try {
      transform.setRunning(true);
      if (transform instanceof BaseTransform<?, ?> base) {
        ownedInputs = base.bindAdaptiveInputs();
      }
      transform.setExecutionStartDate(new Date());
      transform.getLogChannel().snap(Metrics.METRIC_TRANSFORM_EXECUTION_START);

      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString("System.Log.StartingToRun"));
      }

      // A debug session parks the thread here until the controller grants a row.
      // A normal run leaves the controller null and keeps the tight processRow loop.
      DebugController debug = debugController();
      while (true) {
        if (debug != null && !debug.beforeProcessRow(transform)) {
          break;
        }
        boolean keepGoing = false;
        boolean completedRow = false;
        try {
          keepGoing = transform.processRow();
          completedRow = keepGoing;
        } finally {
          if (debug != null) {
            debug.afterProcessRow(transform, completedRow);
          }
        }
        if (!keepGoing || transform.isStopped()) {
          if (debug != null && !keepGoing) {
            debug.transformEnded(transform);
          }
          break;
        }
      }
    } catch (Throwable t) {
      failure = t;
      try {
        // check for OOME
        if (t instanceof OutOfMemoryError) {
          // Handle this different with as less overhead as possible to get an error message in the
          // log.
          // Otherwise it crashes likely with another OOME in Me$$ages.getString() and does not log
          // nor call the setErrors() and stopAll() below.
          log.logError("UnexpectedError: ", t);
        } else {
          t.printStackTrace();
          log.logError(BaseMessages.getString("System.Log.UnexpectedError"), t);
        }

        String logChannelId = log.getLogChannelId();
        ILoggingObject loggingObject = LoggingRegistry.getInstance().getLoggingObject(logChannelId);
        String parentLogChannelId = loggingObject.getParent().getLogChannelId();
        List<String> logChannelChildren =
            LoggingRegistry.getInstance().getLogChannelChildren(parentLogChannelId);
        int childIndex = Const.indexOfString(log.getLogChannelId(), logChannelChildren);
        if (log.isDebug()) {
          log.logDebug(
              "child index = "
                  + childIndex
                  + ", logging object : "
                  + loggingObject
                  + " parent="
                  + parentLogChannelId);
        }
        HopLogStore.getAppender().getBuffer("2bcc6b3f-c660-4a8b-8b17-89e8cbd5b29b", false);
      } catch (OutOfMemoryError e) {
        e.printStackTrace();
      } finally {
        transform.setErrors(1);
        // Before stopping the others: the first transform to report is the root cause
        if (transform.getPipeline() instanceof Pipeline pipeline) {
          pipeline.reportTransformFailure(transform, FailurePhase.RUN, t);
        }
        transform.stopAll();
      }
    } finally {
      try {
        transform.dispose();
      } catch (Throwable t) {
        if (failure != null && failure != t) {
          failure.addSuppressed(t);
        }
        transform.setErrors(transform.getErrors() + 1);
        if (transform.getPipeline() instanceof Pipeline pipeline) {
          pipeline.reportTransformFailure(transform, FailurePhase.FINISH, t);
        }
        throw t;
      } finally {
        try {
          transform.setExecutionEndDate(new Date());
          // If the transform was stopped it never flagged the last row
          if (transform.getLastRowWrittenDate() == null) {
            transform.setLastRowWrittenDate(transform.getExecutionEndDate());
          }
          transform.getLogChannel().snap(Metrics.METRIC_TRANSFORM_EXECUTION_STOP);
          try {
            long li = transform.getLinesInput();
            long lo = transform.getLinesOutput();
            long lr = transform.getLinesRead();
            long lw = transform.getLinesWritten();
            long lu = transform.getLinesUpdated();
            long lj = transform.getLinesRejected();
            long e = transform.getErrors();
            if (li > 0 || lo > 0 || lr > 0 || lw > 0 || lu > 0 || lj > 0 || e > 0) {
              log.logBasic(
                  BaseMessages.getString(
                      PKG,
                      "BaseTransform.Log.SummaryInfo",
                      String.valueOf(li),
                      String.valueOf(lo),
                      String.valueOf(lr),
                      String.valueOf(lw),
                      String.valueOf(lu),
                      String.valueOf(e + lj)));
            } else {
              log.logDetailed(
                  BaseMessages.getString(
                      PKG,
                      "BaseTransform.Log.SummaryInfo",
                      String.valueOf(li),
                      String.valueOf(lo),
                      String.valueOf(lr),
                      String.valueOf(lw),
                      String.valueOf(lu),
                      String.valueOf(e + lj)));
            }
          } catch (Throwable t) {
            //
            // it's likely an OOME, so we don't want to introduce overhead by using
            // BaseMessages.getString(), see above
            //
            log.logError("UnexpectedError: " + Const.getStackTracker(t));
          }
        } finally {
          try {
            try {
              ownedInputs.forEach(AdaptiveRowSet::releaseReader);
            } finally {
              combi.announceDisposal();
            }
          } finally {
            transform.markStop();
          }
        }
      }
    }
  }
}
