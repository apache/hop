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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.fieldsplitter.FieldSplitterMeta;
import org.apache.hop.pipeline.transforms.fieldsplitter.FieldSplitterMeta.FSField;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Field splitter as Spark's split, for a plain delimiter into String fields: the parts as Hop's
 * Const.splitString gives them (trailing empty parts dropped), with Hop's conversion of a String
 * into a String. Enclosures, escapes, fields chosen by id, fields of other types, and fields with a
 * null-if, an if-null or a trim (slower as Spark expressions than in Hop) run as Hop's transform.
 */
public class SparkFieldSplitterHandler extends SparkColumnTransformHandler {

  private static List<FSField> fields(FieldSplitterMeta meta) {
    return meta.getFields() == null ? List.of() : meta.getFields();
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    FieldSplitterMeta meta = transformMeta(FieldSplitterMeta.class, transformMeta, pipelineMeta);
    if (!SparkHopColumns.emptyStringIsNull()
        || Utils.isEmpty(variables.resolve(meta.getDelimiter()))
        || !Utils.isEmpty(variables.resolve(meta.getEnclosure()))
        || !Utils.isEmpty(variables.resolve(meta.getEscapeString()))) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IValueMeta split = input.searchValueMeta(meta.getSplitField());
    if (split == null || !split.isString() || split.getTrimType() != IValueMeta.TRIM_TYPE_NONE) {
      return false;
    }
    List<FSField> fields = fields(meta);
    if (fields.isEmpty() || !Utils.isEmpty(fields.get(0).getId())) {
      return false;
    }
    for (FSField field : fields) {
      if (!"String".equalsIgnoreCase(Const.NVL(field.getType(), "String"))) {
        return false;
      }
      // A null-if, an if-null or a trim costs more as Spark expressions than Hop's own code
      if (field.getTrimType() != null && field.getTrimType() != IValueMeta.TrimType.NONE
          || !Utils.isEmpty(field.getNullIf())
          || !Utils.isEmpty(field.getIfNull())) {
        return false;
      }
    }
    return true;
  }

  /** The column of the i-th part, worked out once (see {@link #intermediates}). */
  private static final String PARTS = "__hop_field_splitter_parts";

  private static String partColumn(int i) {
    return "__hop_field_splitter_part_" + i;
  }

  @Override
  protected Map<String, Column> intermediates(Context context) throws HopException {
    FieldSplitterMeta meta = context.meta(FieldSplitterMeta.class);
    String delimiter = Pattern.quote(context.variables().resolve(meta.getDelimiter()));
    Column value = SparkHopColumns.col(meta.getSplitField());
    // Hop splits with String.split, which drops the trailing empty parts: here they are empty
    // strings, which become null like the parts that aren't there
    // In steps, each a column of its own, so that Spark splits once and takes each part once
    Map<String, Column> columns = new LinkedHashMap<>();
    columns.put(PARTS, functions.split(value, delimiter, -1));
    List<FSField> fields = fields(meta);
    for (int i = 0; i < fields.size(); i++) {
      Column part = functions.get(SparkHopColumns.col(PARTS), functions.lit(i));
      // An empty part is null, as an empty String is for Hop
      columns.put(
          partColumn(i),
          functions.when(part.equalTo(""), functions.lit(null).cast("string")).otherwise(part));
    }
    return columns;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Map<String, Column> columns = new HashMap<>();
    List<FSField> fields = fields(context.meta(FieldSplitterMeta.class));
    for (int i = 0; i < fields.size(); i++) {
      Column part = SparkHopColumns.col(partColumn(i));
      // Hop's convertDataFromString without a null-if, an if-null or a trim: a part of only
      // spaces is empty
      Column onlySpaces =
          functions.regexp_like(
              part, functions.lit("\\A" + SparkStringOperationsHandler.SPACE + "*\\z"));
      columns.put(
          fields.get(i).getName(),
          functions
              .when(part.isNull(), functions.lit(null).cast("string"))
              .when(onlySpaces, functions.lit(Const.NULL_STRING))
              .otherwise(part));
    }
    return columns;
  }

  @Override
  protected String describe() {
    return "field split with Spark's split";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(FieldSplitterMeta.class)
        .read("delimiter", "enclosure", "escapeString", "splitField", "fields.name", "fields.type")
        // A part by id, a trim, a null-if or an if-null runs as Hop's transform
        .declined(
            "fields.id", "fields.idRemoved", "fields.trimType", "fields.nullIf", "fields.ifNull")
        .outputFields("fields.length", "fields.precision", "keepSplitField")
        // Only for parts that aren't Strings, which run as Hop's transform
        .noEffect("fields.currency", "fields.decimal", "fields.format", "fields.group");
  }
}
