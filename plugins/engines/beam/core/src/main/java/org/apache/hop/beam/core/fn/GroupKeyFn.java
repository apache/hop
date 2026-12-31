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

package org.apache.hop.beam.core.fn;

import java.io.Serial;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.JsonRowMeta;

/**
 * Gives every row its {@link RowKey}, so that a {@code GroupByKey} puts the rows the transform
 * compares as equal together.
 */
public class GroupKeyFn extends DoFn<HopRow, KV<String, HopRow>> {
  @Serial private static final long serialVersionUID = 1L;

  private final String transformName;
  private final String inputRowMetaJson;
  private final RowKey rowKey;

  public GroupKeyFn(String transformName, String inputRowMetaJson, RowKey rowKey) {
    this.transformName = transformName;
    this.inputRowMetaJson = inputRowMetaJson;
    this.rowKey = rowKey;
  }

  @Setup
  public void setUp() {
    try {
      BeamHop.init();
      rowKey.init(JsonRowMeta.fromJson(inputRowMetaJson));
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Unable to set up the key fields of transform '" + transformName + "'", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    HopRow row = context.element();
    try {
      context.output(KV.of(rowKey.text(row.getRow()), row));
    } catch (HopValueException e) {
      throw new HopRuntimeException(
          "Unable to find the key of a row of transform '" + transformName + "'", e);
    }
  }
}
