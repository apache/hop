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
package org.apache.hop.spark.core;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * The rows of target streams with a layout of their own on the native Spark engine. The rows of all
 * targets leave a generic transform in one tagged Dataset, with the fields of the first target. A
 * transform such as Pipeline executor writes other fields to every target, so a target with another
 * layout gets columns of its own after those, under names that can't clash. Its rows leave the
 * other columns empty, and its branch selects its own.
 */
public final class HopSparkTargetRows {

  /** Prefix of the fields of a target with a layout of its own. */
  public static final String TARGET_FIELD_PREFIX = "_hop_target_";

  private HopSparkTargetRows() {}

  /**
   * The output fields followed by the fields of every target with a layout of its own, renamed.
   *
   * @param targetRowMetas the layout of every target, null for a target that shares the output
   *     fields
   */
  public static IRowMeta combinedRowMeta(IRowMeta outputRowMeta, List<IRowMeta> targetRowMetas) {
    IRowMeta combined = new RowMeta();
    for (IValueMeta valueMeta : outputRowMeta.getValueMetaList()) {
      combined.addValueMeta(valueMeta.clone());
    }
    for (int t = 0; t < targetRowMetas.size(); t++) {
      IRowMeta targetRowMeta = targetRowMetas.get(t);
      for (int i = 0; targetRowMeta != null && i < targetRowMeta.size(); i++) {
        IValueMeta valueMeta = targetRowMeta.getValueMeta(i).clone();
        valueMeta.setName(TARGET_FIELD_PREFIX + t + "_" + i);
        combined.addValueMeta(valueMeta);
      }
    }
    return combined;
  }

  /** Where the fields of target {@code t} start in the combined layout. */
  public static int offset(IRowMeta outputRowMeta, List<IRowMeta> targetRowMetas, int t) {
    if (targetRowMetas.get(t) == null) {
      return 0;
    }
    int offset = outputRowMeta.size();
    for (int i = 0; i < t; i++) {
      offset += targetRowMetas.get(i) == null ? 0 : targetRowMetas.get(i).size();
    }
    return offset;
  }

  /**
   * A row in the combined layout: its fields from {@code offset}, the ones before it empty. Values
   * after the {@code size} fields of the row are dropped, they would end up in the columns of
   * another target.
   */
  public static Object[] toCombined(Object[] row, int offset, int size) {
    if (offset == 0 && row.length <= size) {
      return row;
    }
    Object[] combined = new Object[offset + size];
    System.arraycopy(row, 0, combined, offset, Math.min(size, row.length));
    return combined;
  }

  /** The fields of target {@code t} of the tagged rows, under their own names. */
  public static Dataset<Row> targetColumns(
      Dataset<Row> tagged, IRowMeta outputRowMeta, List<IRowMeta> targetRowMetas, int t)
      throws HopException {
    IRowMeta targetRowMeta = targetRowMetas.get(t);
    // A target that declares no fields reads none: any columns will do, not a Dataset without any
    if (targetRowMeta == null || targetRowMeta.isEmpty()) {
      return HopSparkErrorRows.outputColumns(tagged, outputRowMeta);
    }
    return HopSparkErrorRows.columns(
        tagged, offset(outputRowMeta, targetRowMetas, t), targetRowMeta);
  }
}
