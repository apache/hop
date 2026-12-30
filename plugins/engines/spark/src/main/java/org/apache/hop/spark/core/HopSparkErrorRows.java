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

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;

/**
 * Rows with errors (an error hop) on the native Spark engine. They leave a generic transform in the
 * same tagged Dataset as its other rows, as one more target stream. Their layout differs from the
 * output rows (the fields the transform passed plus the error fields), so every row of that Dataset
 * has both: the output fields, then the error fields under names of their own. An output row leaves
 * the error fields empty, an error row the output fields. Each branch selects its part.
 */
public final class HopSparkErrorRows {

  /** Prefix of the error fields in the combined layout: their own names may clash with outputs. */
  public static final String ERROR_FIELD_PREFIX = "_hop_error_";

  /** Prefix of the tag of an error row, so an error target never matches another target's tag. */
  public static final String ERROR_TAG_PREFIX = "_hop_error_rows:";

  private HopSparkErrorRows() {}

  /** The tag of the rows with errors that go to {@code errorTargetName}. */
  public static String errorTag(String errorTargetName) {
    return ERROR_TAG_PREFIX + errorTargetName;
  }

  /** The output fields followed by the error fields, renamed. */
  public static IRowMeta combinedRowMeta(IRowMeta outputRowMeta, IRowMeta errorRowMeta) {
    IRowMeta combined = new RowMeta();
    for (IValueMeta valueMeta : outputRowMeta.getValueMetaList()) {
      combined.addValueMeta(valueMeta.clone());
    }
    for (int i = 0; i < errorRowMeta.size(); i++) {
      IValueMeta valueMeta = errorRowMeta.getValueMeta(i).clone();
      valueMeta.setName(ERROR_FIELD_PREFIX + i);
      combined.addValueMeta(valueMeta);
    }
    return combined;
  }

  /**
   * Where every field of the error row layout is in a row with errors as the transform hands it on.
   * The layout holds the fields that come into the transform, then the error fields, but a
   * transform can pass the fields of its output instead (Get data from XML does): the error fields
   * then come later in the row. A field is found by its name, as the next transform on the local
   * engine finds it; a field the row doesn't name keeps its position.
   *
   * @param errorRowMeta the layout of the error row
   * @param rowMeta the layout the transform passed with its row with errors
   */
  public static int[] fieldIndexes(IRowMeta errorRowMeta, IRowMeta rowMeta) {
    int[] indexes = new int[errorRowMeta.size()];
    for (int i = 0; i < indexes.length; i++) {
      String name = errorRowMeta.getValueMeta(i).getName();
      if (rowMeta == null
          || (i < rowMeta.size() && name.equals(rowMeta.getValueMeta(i).getName()))) {
        indexes[i] = i;
      } else {
        int index = rowMeta.indexOfValue(name);
        indexes[i] = index < 0 ? i : index;
      }
    }
    return indexes;
  }

  /**
   * An error row in the combined layout: empty output fields, then the values of the error row.
   *
   * @param outputSize the number of output fields
   * @param fieldIndexes where each field of the error row layout is in {@code errorRow}, from
   *     {@link #fieldIndexes}
   */
  public static Object[] toCombined(int outputSize, int[] fieldIndexes, Object[] errorRow) {
    Object[] combined = new Object[outputSize + fieldIndexes.length];
    if (errorRow != null) {
      for (int i = 0; i < fieldIndexes.length; i++) {
        if (fieldIndexes[i] < errorRow.length) {
          combined[outputSize + i] = errorRow[fieldIndexes[i]];
        }
      }
    }
    return combined;
  }

  /** The output fields of the tagged rows (the columns after the tag), under their own names. */
  public static Dataset<Row> outputColumns(Dataset<Row> tagged, IRowMeta outputRowMeta) {
    String[] columns = tagged.columns();
    List<Column> selected = new ArrayList<>();
    for (int i = 0; i < outputRowMeta.size(); i++) {
      selected.add(column(columns[1 + i]));
    }
    return tagged.select(selected.toArray(new Column[0]));
  }

  /**
   * The error fields of the tagged rows, under the names of the error row.
   *
   * @param outputRowMeta the fields in front of the error fields: of the output and the targets
   */
  @SuppressWarnings("javabugs:S2259") // only called with the error hop's row layout, never null
  public static Dataset<Row> errorColumns(
      Dataset<Row> tagged, IRowMeta outputRowMeta, IRowMeta errorRowMeta) throws HopException {
    return columns(tagged, outputRowMeta.size(), errorRowMeta);
  }

  /** The fields of a layout from {@code offset} in the tagged rows, under their own names. */
  static Dataset<Row> columns(Dataset<Row> tagged, int offset, IRowMeta rowMeta)
      throws HopException {
    String[] columns = tagged.columns();
    StructType schema = HopSparkRowConverter.toStructType(rowMeta);
    List<Column> selected = new ArrayList<>();
    for (int i = 0; i < rowMeta.size(); i++) {
      selected.add(column(columns[1 + offset + i]).as(schema.fields()[i].name()));
    }
    return tagged.select(selected.toArray(new Column[0]));
  }

  private static Column column(String name) {
    return functions.col("`" + name.replace("`", "``") + "`");
  }
}
