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

package org.apache.hop.beam.core.transform;

import java.io.Serial;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * Runs a Hop transform on groups of rows, spread over the workers: all rows with the same key
 * values are in one group (see {@link RowBlocks#inGroups}). For a transform that has to see every
 * row of a key, in any order and among rows of other keys, such as Unique rows (HashSet).
 *
 * <p>The groups of a bundle go into one run of the transform, one after the other, until the run
 * has had {@link #ROWS_PER_RUN} rows. The next group then starts a new run, so that what the
 * transform remembers does not grow with the number of rows on a worker. After a Beam window a
 * bundle can hold a group for several windows: there every group is a run of its own.
 */
public class TransformRowGroupsFn extends DoFn<KV<Integer, Iterable<byte[]>>, HopRow> {
  @Serial private static final long serialVersionUID = 1L;

  /** A run of the transform ends with the group that brings it to this many rows. */
  static final int ROWS_PER_RUN = 250_000;

  private final TransformFn transformFn;
  private final Coder<HopRow> rowCoder;

  public TransformRowGroupsFn(TransformFn transformFn, Coder<HopRow> rowCoder) {
    this.transformFn = transformFn;
    this.rowCoder = rowCoder;
  }

  @ProcessElement
  public void processElement(ProcessContext context, BoundedWindow window) {
    try {
      Iterable<HopRow> rows = RowBlocks.rows(context.element().getValue(), rowCoder);
      TransformFn.InitContext initContext = new TransformFn.ProcessInitContext(context);
      TransformFn.TupleOutputContext<HopRow> output =
          (tupleTag, row) -> context.output(tupleTag, row);
      if (window != GlobalWindow.INSTANCE) {
        transformFn.processWholeStream(rows, initContext, output);
        return;
      }
      transformFn.processGroup(rows, initContext, output, window, context.timestamp());
      if (transformFn.getRunRows() >= ROWS_PER_RUN) {
        transformFn.finishRun(output);
      }
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Error executing transform '" + transformFn.getTransformName() + "' on a group of rows",
          e);
    }
  }

  @FinishBundle
  public void finishBundle(FinishBundleContext context) {
    try {
      // The rows written at the end get the timestamp and window of the last group
      transformFn.finishRun(context);
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Error finishing the groups of rows of transform '"
              + transformFn.getTransformName()
              + "'",
          e);
    }
  }

  @Teardown
  public void tearDown() {
    transformFn.tearDown();
  }
}
