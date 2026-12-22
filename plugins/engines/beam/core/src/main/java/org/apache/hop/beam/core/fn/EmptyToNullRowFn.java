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

package org.apache.hop.beam.core.fn;

import org.apache.beam.sdk.transforms.DoFn;
import org.apache.hop.beam.core.HopRow;

/**
 * Emits one row when an input received no rows: null everywhere, 0 at the given positions. A
 * Parquet input sends an all-null row, a Memory group by 0 for its counts.
 */
public class EmptyToNullRowFn extends DoFn<Long, HopRow> {
  private final int width;
  private final int[] zeroIndexes;

  public EmptyToNullRowFn(int width) {
    this(width, new int[0]);
  }

  public EmptyToNullRowFn(int width, int[] zeroIndexes) {
    this.width = width;
    this.zeroIndexes = zeroIndexes;
  }

  @ProcessElement
  public void process(@Element Long count, OutputReceiver<HopRow> output) {
    if (count != null && count == 0L) {
      Object[] row = new Object[width];
      for (int index : zeroIndexes) {
        row[index] = 0L;
      }
      output.output(new HopRow(row));
    }
  }
}
