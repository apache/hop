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
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * Runs a transform once on all its rows, grouped by key: for a transform that needs the rows of a
 * key next to each other ({@link TransformGroupsFn}) and is set to run once with {@code
 * SINGLE_BEAM}. After a Beam window it runs once for every window.
 */
public class TransformAllGroupsFn extends DoFn<KV<Void, Iterable<Iterable<HopRow>>>, HopRow> {
  @Serial private static final long serialVersionUID = 95700000000000004L;

  private final TransformFn transformFn;

  public TransformAllGroupsFn(TransformFn transformFn) {
    this.transformFn = transformFn;
  }

  /** The rows of the groups, one group after the other. */
  static Iterable<HopRow> rows(Iterable<Iterable<HopRow>> groups) {
    return () ->
        StreamSupport.stream(groups.spliterator(), false)
            .flatMap(group -> StreamSupport.stream(group.spliterator(), false))
            .iterator();
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    try {
      transformFn.processWholeStream(
          rows(context.element().getValue()),
          new TransformFn.ProcessInitContext(context),
          (tupleTag, row) -> context.output(tupleTag, row));
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Error executing transform '" + transformFn.getTransformName() + "' on all its groups",
          e);
    }
  }

  @Teardown
  public void tearDown() {
    transformFn.tearDown();
  }
}
