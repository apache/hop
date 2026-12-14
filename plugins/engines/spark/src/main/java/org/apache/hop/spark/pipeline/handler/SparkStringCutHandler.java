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

package org.apache.hop.spark.pipeline.handler;

import java.util.HashMap;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.stringcut.StringCut;
import org.apache.hop.pipeline.transforms.stringcut.StringCutField;
import org.apache.hop.pipeline.transforms.stringcut.StringCutMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * String cut as Spark expressions. The cut positions are fixed, so every rule of the transform (a
 * cut past the end or reversed is null, negative positions count from the end, some combinations
 * leave the value as it is) becomes an expression on the length of the value. Fields that aren't
 * plain Strings run as Hop's transform: Hop turns them into text with their format first.
 */
public class SparkStringCutHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop no row goes to it: Hop's transform only reads its fields as text, which can't
   * fail.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    for (StringCutField field :
        transformMeta(StringCutMeta.class, transformMeta, pipelineMeta).getFields()) {
      IValueMeta valueMeta = input.searchValueMeta(field.getFieldInStream());
      if (valueMeta == null
          || !valueMeta.isString()
          || valueMeta.getTrimType() != IValueMeta.TRIM_TYPE_NONE) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Map<String, Column> columns = new HashMap<>();
    for (StringCutField field : context.meta(StringCutMeta.class).getFields()) {
      String in = field.getFieldInStream();
      String out = context.variables().resolve(field.getFieldOutStream());
      int from = position(context, field.getCutFrom());
      int to = position(context, field.getCutTo());
      columns.put(Utils.isEmpty(out) ? in : out, cut(SparkHopColumns.col(in), from, to));
    }
    return columns;
  }

  private static int position(Context context, String text) {
    String resolved = context.variables().resolve(text);
    return Utils.isEmpty(resolved) ? 0 : Const.toInt(resolved, 0);
  }

  /** The transform's cutString(value, from, to) for fixed positions. */
  static Column cut(Column value, int from, int to) {
    Column length = functions.length(value);
    Column nothing = functions.lit(null).cast("string");
    Column result;
    if (from >= 0 && to >= 0) {
      if (to < from) {
        result = nothing;
      } else if (to == 0) {
        // No branch of the transform applies: the value as it is
        result = value;
      } else {
        // substring(from, min(to, length))
        Column end = functions.least(functions.lit(to), length);
        result =
            functions
                .when(length.lt(from), nothing)
                .otherwise(value.substr(functions.lit(from + 1), end.minus(from)));
      }
    } else if (from < 0 && to < 0) {
      if (from < to) {
        result = nothing;
      } else {
        // to becomes -length when it reaches past the start; substring(length + to, length + from)
        Column start = length.plus(functions.greatest(functions.lit(to), length.multiply(-1)));
        Column end = length.plus(from);
        result =
            functions
                .when(length.lt(-from), nothing)
                .otherwise(value.substr(start.plus(1), end.minus(start)));
      }
    } else if (from == 0) {
      // from 0, to < 0: the last -to characters, or all of them
      Column start = length.plus(functions.greatest(functions.lit(to), length.multiply(-1)));
      result = value.substr(start.plus(1), length.minus(start));
    } else {
      // A positive start with a negative end, or the other way round: as it is
      result = value;
    }
    // Spark counts characters, Java UTF-16 units: the same for ASCII, which has one byte each.
    // Other values get Hop's own cut.
    Column ascii = functions.octet_length(value).equalTo(length);
    Column hop =
        functions
            .udf(
                (UDF1<String, String>) text -> StringCut.cutString(text, from, to),
                DataTypes.StringType)
            .apply(value);
    // A null or empty value stays as it is
    return functions
        .when(value.isNull().or(value.equalTo("")), value)
        .when(ascii, result)
        .otherwise(hop);
  }

  @Override
  protected String describe() {
    return "strings cut with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(StringCutMeta.class)
        .read("fields.cutFrom", "fields.cutTo", "fields.fieldInStream", "fields.fieldOutStream");
  }
}
