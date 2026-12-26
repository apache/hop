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
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * Runs a transform on its rows grouped by key: Group by, Unique rows and Row denormaliser need the
 * rows of a key next to each other, as sorted rows arrive on the local engine. A {@code GroupByKey}
 * on the key fields gives them that. The groups of a bundle go into one run of the transform, one
 * group after the other, and the run ends with the bundle, so a group never ends half way.
 *
 * <p>After a Beam window a bundle can hold the same key for several windows, one after the other:
 * in one run the transform would make one group of them. So in windows every group is a run of its
 * own, and its rows stay in its window.
 */
public class TransformGroupsFn extends DoFn<KV<String, Iterable<HopRow>>, HopRow> {
  @Serial private static final long serialVersionUID = 95700000000000003L;

  private final TransformFn transformFn;

  public TransformGroupsFn(TransformFn transformFn) {
    this.transformFn = transformFn;
  }

  @ProcessElement
  public void processElement(ProcessContext context, BoundedWindow window) {
    try {
      if (window != GlobalWindow.INSTANCE) {
        transformFn.processWholeStream(
            context.element().getValue(),
            new TransformFn.ProcessInitContext(context),
            (tupleTag, row) -> context.output(tupleTag, row));
        return;
      }
      transformFn.processGroup(
          context.element().getValue(),
          new TransformFn.ProcessInitContext(context),
          (tupleTag, row) -> context.output(tupleTag, row),
          window,
          context.timestamp());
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
