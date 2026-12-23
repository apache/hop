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

import java.math.BigDecimal;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.nullif.NullIfField;
import org.apache.hop.pipeline.transforms.nullif.NullIfMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Null if as Spark expressions: a field equal to its value becomes null. The value is converted
 * once, on the driver, as Hop converts it (the field's type and mask). String fields that compare
 * case-insensitively or with a collator, and types without an exact Spark equality, run as Hop's
 * transform.
 */
public class SparkNullIfHandler extends SparkColumnTransformHandler {

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    for (NullIfField field :
        transformMeta(NullIfMeta.class, transformMeta, pipelineMeta).getFields()) {
      IValueMeta valueMeta = input.searchValueMeta(field.getName());
      if (valueMeta == null || !comparable(valueMeta)) {
        return false;
      }
    }
    return true;
  }

  private static boolean comparable(IValueMeta valueMeta) {
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_STRING ->
          // Hop compares the field's text, which a trim type changes
          valueMeta.isCollatorDisabled()
              && !valueMeta.isCaseInsensitive()
              && !valueMeta.isIgnoreWhitespace()
              && valueMeta.getTrimType() == IValueMeta.TRIM_TYPE_NONE;
      case IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE,
          IValueMeta.TYPE_TIMESTAMP ->
          true;
      default -> false;
    };
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    // A field listed twice, or in another case, is one field: its values go through each in turn
    Map<String, Column> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (NullIfField field : context.meta(NullIfMeta.class).getFields()) {
      String text = Const.NVL(field.getValue(), "");
      IValueMeta valueMeta = context.inputRowMeta().searchValueMeta(field.getName());
      String name = valueMeta.getName();
      // As the transform does: the text in the field's type, with the field's mask
      ValueMetaString textMeta = new ValueMetaString();
      textMeta.setConversionMask(valueMeta.getConversionMask());
      Object nullValue;
      try {
        nullValue = valueMeta.convertData(textMeta, text);
      } catch (HopValueException e) {
        // Hop's transform stops on its first row
        throw new NotNativeException(
            "value '" + text + "' isn't a " + valueMeta.getTypeDesc() + " of field " + name, e);
      }
      Column column = columns.getOrDefault(name, SparkHopColumns.col(name));
      Column equal;
      if (nullValue == null || valueMeta.isNull(nullValue)) {
        if (!valueMeta.isString()) {
          // Nothing that isn't null equals a null value
          continue;
        }
        // An empty value: Hop's null, which an empty string is too
        equal = column.equalTo("");
      } else {
        equal = matchesNullValue(column, valueMeta, nullValue);
      }
      columns.put(
          name,
          functions
              .when(equal, SparkHopColumns.literal(valueMeta, null))
              .otherwise(SparkHopColumns.as(column, valueMeta)));
    }
    return columns;
  }

  /** Whether a value equals the null value as IValueMeta.compare has it. */
  @SuppressWarnings("javabugs:S2259") // callers return early for a null value
  private static Column matchesNullValue(Column column, IValueMeta valueMeta, Object nullValue)
      throws HopException {
    if (valueMeta.isBigNumber()) {
      BigDecimal number = ((BigDecimal) nullValue).stripTrailingZeros();
      if (number.scale() > 18 || number.precision() - number.scale() > 20) {
        // Spark's decimal(38,18) would round it
        throw new NotNativeException("value " + number + " doesn't fit a Spark decimal", null);
      }
    }
    Column value = SparkHopColumns.literal(valueMeta, nullValue);
    return switch (valueMeta.getType()) {
      // Hop compares dates to the millisecond
      case IValueMeta.TYPE_DATE -> functions.date_trunc("millisecond", column).equalTo(value);
      case IValueMeta.TYPE_NUMBER -> {
        double number = (Double) nullValue;
        if (number != 0.0) {
          yield column.equalTo(value);
        }
        // Double.compare tells -0.0 from 0.0, Spark's = doesn't
        boolean negative = Double.compare(number, 0.0) < 0;
        yield column
            .equalTo(value)
            .and(column.cast("string").startsWith("-").equalTo(functions.lit(negative)));
      }
      default -> column.equalTo(value);
    };
  }

  @Override
  protected String describe() {
    return "values made null with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(NullIfMeta.class).read("fields.name", "fields.value");
  }
}
