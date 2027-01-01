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
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.pipeline.Pipeline;

/**
 * Passes on the last row of every bundle, per window, and counts all of them as read by the
 * transform. For a transform on the whole stream that only needs one of its rows, or only needs to
 * know whether there are any: one worker then gets a row per bundle instead of every row.
 */
class OneRowPerBundleFn extends DoFn<HopRow, HopRow> {
  @Serial private static final long serialVersionUID = 1L;

  private final Counter readCounter;

  private transient Map<BoundedWindow, HopRow> lastRows;

  OneRowPerBundleFn(String transformName) {
    this.readCounter = Metrics.counter(Pipeline.METRIC_NAME_READ, transformName);
  }

  @StartBundle
  public void startBundle() {
    lastRows = new HashMap<>();
  }

  @ProcessElement
  public void processElement(ProcessContext context, BoundedWindow window) {
    readCounter.inc();
    // Session windows start as a window per row: those rows go on as they are
    if (lastRows.containsKey(window) || lastRows.size() < RowBlocks.MAX_OPEN_WINDOWS) {
      lastRows.put(window, context.element());
    } else {
      context.output(context.element());
    }
  }

  @FinishBundle
  public void finishBundle(FinishBundleContext context) {
    lastRows.forEach((window, row) -> context.output(row, window.maxTimestamp(), window));
    lastRows = null;
  }
}
