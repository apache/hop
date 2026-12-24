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
 *
 */

package org.apache.hop.beam.core.fn;

import java.io.Serial;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.pipeline.DeclaredRowLayout;

/**
 * Puts the rows of one input of a transform with several inputs into the layout of its first input.
 * Beam merges the inputs into one, and the transform reads every row with the layout of the first
 * input, by position. The values are taken by name: a field this input lacks is null, a field of
 * another type is converted.
 */
public class ToLayoutFn extends DoFn<HopRow, HopRow> {
  @Serial private static final long serialVersionUID = 1L;

  private final String transformName;
  private final String fromRowMetaJson;
  private final String toRowMetaJson;

  private transient IRowMeta fromRowMeta;
  private transient IRowMeta toRowMeta;
  private transient int[] indexes;
  private transient boolean[] convert;

  /**
   * @param transformName the transform with several inputs
   * @param fromRowMetaJson the layout of this input
   * @param toRowMetaJson the layout of the first input
   */
  public ToLayoutFn(String transformName, String fromRowMetaJson, String toRowMetaJson) {
    this.transformName = transformName;
    this.fromRowMetaJson = fromRowMetaJson;
    this.toRowMetaJson = toRowMetaJson;
  }

  /**
   * Whether rows of one layout need mapping to be read with another: not when they start with the
   * fields of the other layout, by name and with readable types.
   */
  public static boolean needsMapping(IRowMeta from, IRowMeta to) {
    if (from.size() < to.size()) {
      return true;
    }
    for (int i = 0; i < to.size(); i++) {
      IValueMeta toField = to.getValueMeta(i);
      IValueMeta fromField = from.getValueMeta(i);
      if (!toField.getName().equalsIgnoreCase(fromField.getName())
          || !DeclaredRowLayout.readableAs(toField, fromField)) {
        return true;
      }
    }
    return false;
  }

  @Setup
  public void setUp() {
    try {
      BeamHop.init();
      fromRowMeta = JsonRowMeta.fromJson(fromRowMetaJson);
      toRowMeta = JsonRowMeta.fromJson(toRowMetaJson);
      indexes = new int[toRowMeta.size()];
      convert = new boolean[toRowMeta.size()];
      for (int i = 0; i < indexes.length; i++) {
        IValueMeta toField = toRowMeta.getValueMeta(i);
        indexes[i] = fromRowMeta.indexOfValue(toField.getName());
        convert[i] =
            indexes[i] >= 0
                && !DeclaredRowLayout.readableAs(toField, fromRowMeta.getValueMeta(indexes[i]));
      }
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Unable to set up the layout of an input of transform '" + transformName + "'", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    Object[] row = context.element().getRow();
    Object[] mapped = new Object[toRowMeta.size()];
    for (int i = 0; i < indexes.length; i++) {
      if (indexes[i] < 0) {
        continue;
      }
      Object value = row[indexes[i]];
      if (convert[i]) {
        try {
          value =
              toRowMeta.getValueMeta(i).convertData(fromRowMeta.getValueMeta(indexes[i]), value);
        } catch (HopValueException e) {
          throw new HopRuntimeException(
              "Unable to convert field '"
                  + toRowMeta.getValueMeta(i).getName()
                  + "' of an input of transform '"
                  + transformName
                  + "' to the layout of its first input",
              e);
        }
      }
      mapped[i] = value;
    }
    context.output(new HopRow(mapped));
  }
}
