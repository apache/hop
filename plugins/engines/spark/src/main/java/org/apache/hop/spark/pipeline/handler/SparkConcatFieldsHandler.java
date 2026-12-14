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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.concatfields.ConcatField;
import org.apache.hop.pipeline.transforms.concatfields.ConcatFieldsMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Concat fields as Spark's concat_ws: a null value becomes the field's null string, an empty value
 * is left out when the transform skips empty values, and every value is enclosed when the transform
 * forces the enclosure. Numbers are written with the mask and symbols of the incoming field, as Hop
 * does (the transform's own format column has no effect). Dates, booleans, number masks Spark can't
 * write (see {@link SparkHopColumns#text}) and fields with a trim (slower as a Spark expression
 * than in Hop) get their text from Hop's own code as a Spark function.
 */
public class SparkConcatFieldsHandler extends SparkColumnTransformHandler {

  private record Part(String name, String nullString, String trimType) {}

  private static List<Part> parts(ConcatFieldsMeta meta, IRowMeta input) {
    List<Part> parts = new ArrayList<>();
    List<ConcatField> fields = meta.getOutputFields();
    if (fields == null || fields.isEmpty()) {
      for (IValueMeta valueMeta : input.getValueMetaList()) {
        parts.add(new Part(valueMeta.getName(), "", "none"));
      }
    } else {
      for (ConcatField field : fields) {
        parts.add(
            new Part(
                field.getName(),
                Const.NVL(field.getNullString(), ""),
                Const.NVL(field.getTrimType(), "none")));
      }
    }
    return parts;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    ConcatFieldsMeta meta = transformMeta(ConcatFieldsMeta.class, transformMeta, pipelineMeta);
    if (meta.isForceEnclosure() && Utils.isEmpty(meta.getEnclosure())) {
      return false;
    }
    for (Part part : parts(meta, input)) {
      if (input.searchValueMeta(part.name()) == null) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    ConcatFieldsMeta meta = context.meta(ConcatFieldsMeta.class);
    String separator = Const.NVL(context.variables().resolve(meta.getSeparator()), "");
    boolean skipEmpty = meta.isSkipValueEmpty();
    boolean enclose = meta.isForceEnclosure();
    String enclosure = meta.getEnclosure();
    String target = meta.getExtraFields().getTargetFieldName();

    List<Column> values = new ArrayList<>();
    for (Part part : parts(meta, context.inputRowMeta())) {
      IValueMeta valueMeta = context.inputRowMeta().searchValueMeta(part.name());
      Column column = SparkHopColumns.col(part.name());
      int trimType = ValueMetaBase.getTrimTypeByCode(part.trimType());
      Column text =
          trimType == IValueMeta.TRIM_TYPE_NONE ? SparkHopColumns.text(column, valueMeta) : null;
      if (text == null) {
        // Hop's own text and trim: Spark can't write the value as Hop does, or trims slower
        text = SparkHopText.column(column, valueMeta, trimType);
      }
      Column value =
          functions
              .when(SparkHopColumns.isNull(column, valueMeta), functions.lit(part.nullString()))
              .otherwise(text);
      if (skipEmpty) {
        // concat_ws leaves out nulls
        value = functions.when(value.equalTo(""), functions.lit(null)).otherwise(value);
      }
      if (enclose) {
        value = functions.concat(functions.lit(enclosure), value, functions.lit(enclosure));
      }
      values.add(value);
    }
    Map<String, Column> columns = new HashMap<>();
    columns.put(
        target,
        values.isEmpty()
            ? functions.lit("")
            : functions.concat_ws(separator, values.toArray(new Column[0])));
    return columns;
  }

  @Override
  protected String describe() {
    return "fields concatenated with Spark's concat_ws";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(ConcatFieldsMeta.class)
        .read(
            "enclosure",
            "forceEnclosure",
            "separator",
            "skipValueEmpty",
            "outputFields.name",
            "outputFields.nullString",
            "outputFields.trimType",
            "extraFields.targetFieldName")
        .outputFields("extraFields.removeSelectedFields", "extraFields.targetFieldLength")
        // Hop's transform writes a value with the metadata of its input field
        .noEffect(
            "outputFields.currencySymbol",
            "outputFields.decimalSymbol",
            "outputFields.format",
            "outputFields.groupingSymbol",
            "outputFields.length",
            "outputFields.precision",
            "outputFields.type");
  }
}
