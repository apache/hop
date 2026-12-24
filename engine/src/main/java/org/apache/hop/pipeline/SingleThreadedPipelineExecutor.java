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

package org.apache.hop.pipeline;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.execution.context.ExecutionScope;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.pipeline.transform.stream.IStream;

@Getter
@Setter
public class SingleThreadedPipelineExecutor {

  private List<TransformMetaDataCombi> transforms;

  private Pipeline pipeline;
  private boolean[] done;
  private int nrDone;
  private int exceptionsRaisedCounter;
  private boolean handleExceptionsExternally;
  private TransformMetaDataCombi inProcessCombi;
  private List<List<IStream>> transformInfoStreams;
  private List<List<IRowSet>> transformInfoRowSets;
  private ILogChannel log;

  /**
   * Whether every iteration ends with {@link
   * org.apache.hop.pipeline.transform.ITransform#batchComplete()}. A caller that feeds rows in
   * small portions, such as one Beam bundle row by row, turns it off and calls {@link
   * #batchComplete()} once the portion is complete: otherwise a transform that writes or groups per
   * batch would flush or end its group after every row.
   */
  @Getter @Setter private boolean batchCompleteAfterIteration = true;

  private static final String CONST_SEPARATOR =
      "-------------------------------------------------------";

  public SingleThreadedPipelineExecutor(Pipeline pipeline) {
    initializeObject(pipeline, false);
  }

  public SingleThreadedPipelineExecutor(Pipeline pipeline, boolean handleExceptionsExternally) {
    initializeObject(pipeline, handleExceptionsExternally);
  }

  public void initializeObject(final Pipeline pipeline, boolean handleExceptionsExternally) {

    this.pipeline = pipeline;
    this.handleExceptionsExternally = handleExceptionsExternally;
    this.log = pipeline.getLogChannel();
    transforms = pipeline.getTransforms();

    sortTransforms();

    done = new boolean[transforms.size()];
    nrDone = 0;

    transformInfoStreams = new ArrayList<>();
    transformInfoRowSets = new ArrayList<>();
    for (TransformMetaDataCombi combi : transforms) {
      List<IStream> infoStreams =
          combi.transformMeta.getTransform().getTransformIOMeta().getInfoStreams();
      transformInfoStreams.add(infoStreams);
      List<IRowSet> infoRowSets = new ArrayList<>();
      for (IStream infoStream : infoStreams) {
        IRowSet infoRowSet =
            pipeline.findRowSet(infoStream.getTransformName(), 0, combi.transformName, 0);
        if (infoRowSet != null) {
          infoRowSets.add(infoRowSet);
        }
      }
      transformInfoRowSets.add(infoRowSets);
    }
  }

  /** Sort the transforms from start to finish... */
  private void sortTransforms() {

    // The bubble sort algorithm in contrast to the QuickSort or MergeSort
    // algorithms
    // does indeed cover all possibilities.
    // Sorting larger pipelines with hundreds of transforms might be too slow
    // though.
    // We should consider caching PipelineMeta.findPrevious() results in that case.
    //
    pipeline.getPipelineMeta().clearCaches();

    //
    // Cocktail sort (bi-directional bubble sort)
    //
    // Original sort was taking 3ms for 30 transforms
    // cocktail sort takes about 8ms for the same 30, but it works :)

    // set these to true if you are working on this algorithm and don't like
    // flying blind.
    //
    boolean testing = true; // log sort details

    int transformsMinSize = 0;
    int transformsSize = transforms.size();

    // Noticed a problem with an immediate shrinking iteration window
    // trapping rows that need to be sorted.
    // This threshold buys us some time to get the sorting close before
    // starting to decrease the window size.
    //
    // TODO: this could become much smarter by tracking row movement
    // and reacting to that each outer iteration verses
    // using a threshold.
    //
    // After this many iterations enable trimming inner iteration
    // window on no change being detected.
    //
    int windowShrinkThreshold = (int) Math.round(transformsSize * 0.75);

    // give ourselves some room to sort big lists. the window threshold should
    // stop us before reaching this anyway.
    //
    int totalIterations = transformsSize * 2;
    int actualIterations = 0;

    boolean isBefore = false;
    boolean forwardChange = false;
    boolean backwardChange = false;

    boolean lastForwardChange = true;
    boolean keepSortingForward = true;

    TransformMetaDataCombi one = null;
    TransformMetaDataCombi two = null;

    StringBuilder tLogString = new StringBuilder(); // this helps group our
    // output so other threads
    // don't get logs in our
    // output.
    tLogString.append(CONST_SEPARATOR).append("\n");
    tLogString.append("--SingleThreadedPipelineExecutor.sortTransforms(cocktail)").append("\n");
    tLogString.append("--Pipeline: ").append(pipeline.getName()).append("\n");
    tLogString.append("-").append("\n");

    long startTime = System.currentTimeMillis();

    for (int x = 0; x < totalIterations; x++) {

      // Go forward through the list
      //
      if (keepSortingForward) {
        for (int y = transformsMinSize; y < transformsSize - 1; y++) {
          one = transforms.get(y);
          two = transforms.get(y + 1);
          isBefore = pipeline.getPipelineMeta().findPrevious(one.transformMeta, two.transformMeta);
          if (isBefore) {
            // two was found to be positioned BEFORE one so we need to
            // switch them...
            //
            transforms.set(y, two);
            transforms.set(y + 1, one);
            forwardChange = true;
          }
        }
      }

      // Go backward through the list
      //
      for (int z = transformsSize - 1; z > transformsMinSize; z--) {
        one = transforms.get(z);
        two = transforms.get(z - 1);

        isBefore = pipeline.getPipelineMeta().findPrevious(one.transformMeta, two.transformMeta);
        if (!isBefore) {
          // two was found NOT to be positioned BEFORE one so we need to
          // switch them...
          //
          transforms.set(z, two);
          transforms.set(z - 1, one);
          backwardChange = true;
        }
      }

      // Shrink transformsSize(max) if there was no forward change
      //
      if (x > windowShrinkThreshold && !forwardChange) {

        // should we keep going? check the window size
        //
        transformsSize--;
        if (transformsSize <= transformsMinSize) {
          if (testing) {
            tLogString.append(
                String.format(
                    "transformsMinSize:%s  transformsSize:%s", transformsMinSize, transformsSize));
            tLogString
                .append(
                    "transformsSize is <= transformsMinSize.. exiting outer sort loop. index:" + x)
                .append("\n");
          }
          break;
        }
      }

      // shrink transformsMinSize(min) if there was no backward change
      //
      if (x > windowShrinkThreshold && !backwardChange) {

        // should we keep going? check the window size
        //
        transformsMinSize++;
        if (transformsMinSize >= transformsSize) {
          if (testing) {
            tLogString
                .append(
                    String.format(
                        "transformsMinSize:%s  transformsSize:%s",
                        transformsMinSize, transformsSize))
                .append("\n");
            tLogString
                .append(
                    "transformsMinSize is >= transformsSize.. exiting outer sort loop. index:" + x)
                .append("\n");
          }
          break;
        }
      }

      // End of both forward and backward traversal.
      // Time to see if we should keep going.
      //
      actualIterations++;

      if (!forwardChange && !backwardChange) {
        if (testing) {
          tLogString
              .append(
                  String.format(
                      "exiting outer loop because no change was detected going forward or backward."
                          + " index:%s  min:%s  max:%s",
                      x, transformsMinSize, transformsSize))
              .append("\n");
        }
        break;
      }

      //
      // if we are past the first iteration and there has been no change twice,
      // quit doing it!
      //
      if (keepSortingForward && x > 0 && !lastForwardChange && !forwardChange) {
        keepSortingForward = false;
      }
      lastForwardChange = forwardChange;
      forwardChange = false;
      backwardChange = false;
    } // finished sorting

    long endTime = System.currentTimeMillis();
    long totalTime = (endTime - startTime);

    tLogString.append(CONST_SEPARATOR).append("\n");
    tLogString.append("Transforms sort time: " + totalTime + "ms").append("\n");
    tLogString.append("Total iterations: " + actualIterations).append("\n");
    tLogString.append("Transform count: " + transforms.size()).append("\n");
    tLogString.append("Transforms after sort: ").append("\n");
    for (TransformMetaDataCombi combi : transforms) {
      tLogString.append(combi.transform.getTransformName()).append("\n");
    }
    tLogString.append(CONST_SEPARATOR).append("\n");

    if (log.isDetailed()) {
      log.logDetailed(tLogString.toString());
    }
  }

  /**
   * Initializes the transforms that are not initialized yet. Preparing the pipeline already
   * initialized them: a second init() would open everything a second time, such as the child
   * pipeline of a mapping or a database connection, and the first ones would never be closed.
   */
  public boolean init() {

    // Initialize all the transforms...
    //
    for (TransformMetaDataCombi combi : transforms) {
      if (combi.initialized) {
        continue;
      }
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        try {
          boolean ok = combi.transform.init();
          if (!ok) {
            combi.transform.setErrors(combi.transform.getErrors() + 1);
            pipeline.reportTransformFailure(combi.transform, FailurePhase.INIT, null);
            return false;
          }
          combi.initialized = true;
        } catch (Throwable t) {
          pipeline.reportTransformFailure(combi.transform, FailurePhase.INIT, t);
          throw t;
        }
      }
    }
    return true;
  }

  /**
   * Whether the transform has read all its input: every input row set is done, has no rows left,
   * and the transform that writes into it is done. A transform removes a row set it read to the
   * end, so no row sets left means the same.
   *
   * <p>A row set can be marked done between batches: Sort rows calls setOutputDone() in every
   * batchComplete(). In the batch callers (Kafka consumer, Event Hubs listener) more rows follow in
   * the next iteration, so only a finished writer means the end of the input.
   */
  private boolean isAllInputRead(List<IRowSet> rowSets) {
    for (IRowSet rowSet : rowSets) {
      if (!rowSet.isDone() || rowSet.size() > 0 || !isOriginDone(rowSet)) {
        return false;
      }
    }
    return true;
  }

  /**
   * @return true when the transform that writes into the row set is done. A row set without such a
   *     transform comes from a RowProducer, which marks it done once finished() is called.
   */
  private boolean isOriginDone(IRowSet rowSet) {
    for (int i = 0; i < transforms.size(); i++) {
      TransformMetaDataCombi combi = transforms.get(i);
      if (combi.transformName.equals(rowSet.getOriginTransformName())
          && combi.copy == rowSet.getOriginTransformCopy()) {
        return done[i];
      }
    }
    return true;
  }

  /**
   * Completes the batch of rows, for a caller that turned off {@code
   * setBatchCompleteAfterIteration(boolean)}: once the portion of rows is complete, such as at the
   * end of a Beam bundle. Every transform that is not done gets {@link
   * org.apache.hop.pipeline.transform.ITransform#batchComplete()}, in order. A transform after one
   * that writes rows there (Sort rows) first reads those rows. A transform without rows waiting is
   * not asked to process one: it would take the empty input for the end of its input.
   *
   * @throws HopException when a transform fails
   */
  public void batchComplete() throws HopException {
    for (int s = 0; s < transforms.size() && !pipeline.isStopped(); s++) {
      if (done[s]) {
        continue;
      }
      TransformMetaDataCombi combi = transforms.get(s);
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        int nrRows = getTotalRows(combi.transform.getInputRowSets());
        for (int i = 0; i < nrRows && !done[s]; i++) {
          if (!combi.transform.processRow()) {
            done[s] = true;
            nrDone++;
          }
          if (combi.transform.getErrors() > 0) {
            throw new HopException(
                "Transform '" + combi.transformName + "' failed while completing a batch");
          }
        }
        if (!done[s]) {
          combi.transform.batchComplete();
        }
      } catch (Exception e) {
        combi.transform.setErrors(1);
        throw e;
      }
    }
  }

  /**
   * Whether a transform finished: its processRow() returned false.
   *
   * @param transform a transform of the pipeline
   * @return true when the transform is done, false when it runs or is not in the pipeline
   */
  public boolean isDone(ITransform transform) {
    for (int i = 0; i < transforms.size(); i++) {
      if (transforms.get(i).transform == transform) {
        return done[i];
      }
    }
    return false;
  }

  /**
   * Give all transforms in the pipeline the chance to process all rows on input...
   *
   * @return true if more iterations can be performed. False if this is not the case.
   */
  public boolean oneIteration() throws HopException {

    this.exceptionsRaisedCounter = 0;

    try {
      for (int s = 0; s < transforms.size() && !pipeline.isStopped(); s++) {
        if (!done[s]) {

          TransformMetaDataCombi combi = transforms.get(s);
          this.inProcessCombi = combi;
          try (ExecutionScope executionScope =
              ExecutionContexts.activate(combi.transform.getLogChannelId())) {

            // If this transform is waiting for data (text, db, and so on), we simply read all the
            // data
            // This means that it is impractical to use this pipeline type to load large files.
            //
            boolean transformDone = false;
            // A transform that finishes at the end of its input already wrote what it held there:
            // batchComplete() would write it again (Group by, Memory group by, Unique rows)
            //
            boolean finishedAtEndOfInput = false;
            // For every input row we call the processRow() method of the transform.
            //
            List<IRowSet> infoRowSets = transformInfoRowSets.get(s);

            // Loop over info-rowsets FIRST to make sure we support the "Stream Lookup" transform
            // and
            // so
            // on.
            //
            for (IRowSet rowSet : infoRowSets) {
              boolean once = true;
              while (once || (rowSet.size() > 0 && !transformDone)) {
                once = false;
                transformDone = !combi.transform.processRow();
                if (combi.transform.getErrors() > 0) {
                  return false;
                }
              }
            }

            // Do normal processing of input rows...
            //
            List<IRowSet> rowSets = combi.transform.getInputRowSets();

            // If there are no input row sets, we read all rows until finish.
            // This applies to transforms like "Table Input", "Text File Input" and so on.
            // If they do have an input row set, to get filenames or other parameters,
            // we need to handle this in the batchComplete() methods.
            //
            if (rowSets.isEmpty()) {
              while (!transformDone && !pipeline.isStopped()) {
                transformDone = !combi.transform.processRow();
                if (combi.transform.getErrors() > 0) {
                  return false;
                }
              }
            } else {
              // Since we can't be sure that the transform actually reads from the row sets where we
              // measure rows,
              // we simply count the total nr of rows on input. The transforms will find the rows in
              // either row set.
              //
              int nrRows = 0;
              for (IRowSet rowSet : rowSets) {
                nrRows += rowSet.size();
              }

              // Now do the number of processRows() calls.
              //
              for (int i = 0; i < nrRows; i++) {
                transformDone = !combi.transform.processRow();
                if (combi.transform.getErrors() > 0) {
                  return false;
                }
              }

              // All input arrived and was read, but the transform can still have work: a reader
              // going through the file a row named, a mapping, the rows a Table output still holds.
              // Like a transform without input, it is called until it says it is done. Otherwise it
              // never sees the end of its input, and the single-threaded engine, which runs one
              // iteration, disposes it with that work undone.
              //
              if (!transformDone && isAllInputRead(combi.transform.getInputRowSets())) {
                while (!transformDone && !pipeline.isStopped()) {
                  transformDone = !combi.transform.processRow();
                  if (combi.transform.getErrors() > 0) {
                    return false;
                  }
                }
              }
              finishedAtEndOfInput = transformDone;
            }

            // Signal the transform that a batch of rows has passed for this iteration (sort rows
            // and
            // all)
            //
            try {
              if (batchCompleteAfterIteration && !finishedAtEndOfInput) {
                combi.transform.batchComplete();
              }
            } catch (Exception e) {
              combi.transform.setErrors(1);
              throw e;
            }

            if (transformDone) {
              nrDone++;
            }

            done[s] = transformDone;
          }
        }
      }
    } catch (Exception e) {
      pipeline.reportTransformFailure(inProcessCombi.transform, FailurePhase.RUN, e);
      if (handleExceptionsExternally) {
        log.logDebug(
            "An exception was raised during a transform's execution: "
                + inProcessCombi.transformName);
        this.exceptionsRaisedCounter += 1;
      } else {
        throw new HopException("Error performing an iteration in a single threaded pipeline", e);
      }
    }
    return nrDone < transforms.size() && !pipeline.isStopped();
  }

  protected int getTotalRows(List<IRowSet> rowSets) {
    int total = 0;
    for (IRowSet rowSet : rowSets) {
      total += rowSet.size();
    }
    return total;
  }

  @SuppressWarnings("java:S2184") // error counts, cannot overflow
  public long getErrors() {
    return pipeline.getErrors() + this.exceptionsRaisedCounter;
  }

  public Result getResult() {
    return pipeline.getResult();
  }

  public boolean isStopped() {
    return pipeline.isStopped();
  }

  public void startBundle() throws HopException {
    for (TransformMetaDataCombi combi : pipeline.getTransforms()) {
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        combi.transform.startBundle();
      }
    }
  }

  public void finishBundle() throws HopException {
    for (TransformMetaDataCombi combi : pipeline.getTransforms()) {
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        combi.transform.finishBundle();
      }
    }
  }

  public void dispose() {
    Throwable failure = null;
    // Signal every copy before disposing any of them, as downstream cleanup can depend on it.
    for (TransformMetaDataCombi combi : pipeline.getTransforms()) {
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        combi.transform.setOutputDone();
      } catch (Throwable t) {
        combi.transform.setErrors(combi.transform.getErrors() + 1);
        pipeline.reportTransformFailure(combi.transform, FailurePhase.FINISH, t);
        if (failure == null) {
          failure = t;
        } else if (failure != t) {
          failure.addSuppressed(t);
        }
      }
    }
    for (TransformMetaDataCombi combi : transforms) {
      try (ExecutionScope executionScope =
          ExecutionContexts.activate(combi.transform.getLogChannelId())) {
        try {
          combi.transform.dispose();
        } catch (Throwable t) {
          combi.transform.setErrors(combi.transform.getErrors() + 1);
          pipeline.reportTransformFailure(combi.transform, FailurePhase.FINISH, t);
          throw t;
        } finally {
          combi.transform.markStop();
        }
      } catch (Throwable t) {
        // One copy's cleanup or finished listener must not strand the remaining copies.
        if (failure == null) {
          failure = t;
        } else if (failure != t) {
          failure.addSuppressed(t);
        }
      }
    }
    if (failure instanceof Error error) {
      throw error;
    }
    if (failure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    }
  }

  /** Clear the error in the pipeline, clear all the rows from all the row sets... */
  public void clearError() {
    pipeline.clearError();
  }
}
