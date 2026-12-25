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

package org.apache.hop.beam.core.transform;

import java.io.Serial;
import java.util.List;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * Runs a partitioned Hop transform on the rows of one partition at once, as a copy of the transform
 * on the local engine does: the rows of a partition come together, the transform sees the end of
 * its input after the last one, and {@code Internal.Transform.Partition.NR} and {@code
 * Internal.Transform.Partition.ID} name the partition. A partition without rows runs too. The rows
 * arrive as an iterable, so the runner doesn't have to hold a large partition in memory.
 *
 * <p>The transform itself is set up and run by a {@link TransformFn}, again for every partition.
 */
public class TransformPartitionFn extends DoFn<KV<Integer, CoGbkResult>, HopRow> {
  @Serial private static final long serialVersionUID = 1L;

  private final TransformFn transformFn;
  private final List<String> partitionIds;
  private final TupleTag<HopRow> rowsTag;
  private final TupleTag<Iterable<HopRow>> keysTag;

  /**
   * Give one of the two tags; the other tag of the grouped element numbers the partitions.
   *
   * @param partitionIds the partition ids of the transform's partition schema, by partition number
   * @param rowsTag the tag of the rows of the partition, or null
   * @param keysTag the tag of the rows of the partition grouped by key, or null
   */
  public TransformPartitionFn(
      TransformFn transformFn,
      List<String> partitionIds,
      TupleTag<HopRow> rowsTag,
      TupleTag<Iterable<HopRow>> keysTag) {
    this.transformFn = transformFn;
    this.partitionIds = partitionIds;
    this.rowsTag = rowsTag;
    this.keysTag = keysTag;
  }

  /** The rows of the partition: the rows of one key after the other when grouped by key. */
  Iterable<HopRow> rows(CoGbkResult grouped) {
    if (keysTag == null) {
      return grouped.getAll(rowsTag);
    }
    Iterable<Iterable<HopRow>> keys = grouped.getAll(keysTag);
    return () ->
        StreamSupport.stream(keys.spliterator(), false)
            .flatMap(key -> StreamSupport.stream(key.spliterator(), false))
            .iterator();
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    int partitionNr = context.element().getKey();
    try {
      transformFn.processPartition(
          partitionNr,
          partitionIds.get(partitionNr),
          rows(context.element().getValue()),
          new TransformFn.ProcessInitContext(context),
          (tupleTag, row) -> context.output(tupleTag, row));
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Error executing transform '"
              + transformFn.getTransformName()
              + "' on partition "
              + partitionIds.get(partitionNr),
          e);
    }
  }

  @Teardown
  public void tearDown() {
    transformFn.tearDown();
  }
}
