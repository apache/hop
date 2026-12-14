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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.ifnull.Field;
import org.apache.hop.pipeline.transforms.ifnull.IfNullMeta;
import org.apache.hop.pipeline.transforms.ifnull.ValueType;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * If null as Spark expressions: a null (Hop's null, so an empty string too) becomes the field's
 * replacement value. Hop's own transform gives the replacement values once, on the driver, for a
 * row of nulls, whichever way they are set (per field, per type, for all fields, masks, empty
 * strings), so the settings need no reading here.
 */
public class SparkIfNullHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop no row goes to it: Hop's transform converts the same replacement values for
   * every null: worked out once before the run, they fail for every row or for none.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    List<String> fields = new ArrayList<>();
    for (IValueMeta valueMeta : context.outputRowMeta().getValueMetaList()) {
      fields.add(valueMeta.getName());
    }
    Map<String, Object> replacements = probeValues(context, fields);
    Set<String> replaced = replaced(context.meta(IfNullMeta.class), context.outputRowMeta());
    Map<String, Column> columns = new HashMap<>();
    for (IValueMeta valueMeta : context.outputRowMeta().getValueMetaList()) {
      String name = valueMeta.getName();
      Object replacement = replacements.get(name);
      Column field = SparkHopColumns.col(name);
      if (replacement == null) {
        if (replaced.contains(name) && valueMeta.isString()) {
          // Replaced by null: an empty string, which is Hop's null too, becomes null
          columns.put(
              name,
              functions
                  .when(
                      SparkHopColumns.isNull(field, valueMeta),
                      SparkHopColumns.literal(valueMeta, null))
                  .otherwise(SparkHopColumns.as(field, valueMeta)));
        }
        // Not replaced, or a null replaced by null: the field passes as it is
        continue;
      }
      columns.put(
          name,
          functions
              .when(
                  SparkHopColumns.isNull(field, valueMeta),
                  SparkHopColumns.as(functions.lit(replacement), valueMeta))
              .otherwise(SparkHopColumns.as(field, valueMeta)));
    }
    return columns;
  }

  /** The fields the transform replaces nulls of, as it picks them. */
  private static Set<String> replaced(IfNullMeta meta, IRowMeta rowMeta) {
    Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (meta.isSelectFields()) {
      for (Field field : meta.getFields()) {
        names.add(field.getName());
      }
    } else if (meta.isSelectValuesType()) {
      Set<String> types = new HashSet<>();
      for (ValueType valueType : meta.getValueTypes()) {
        types.add(valueType.getName());
      }
      for (IValueMeta valueMeta : rowMeta.getValueMetaList()) {
        if (types.contains(valueMeta.getTypeDesc())) {
          names.add(valueMeta.getName());
        }
      }
    } else {
      for (IValueMeta valueMeta : rowMeta.getValueMetaList()) {
        names.add(valueMeta.getName());
      }
    }
    return names;
  }

  @Override
  protected String describe() {
    return "nulls replaced with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(IfNullMeta.class)
        // Hop's transform gives the replacement values once, on the driver
        .byHop(
            "fields.mask",
            "fields.name",
            "fields.setEmptyString",
            "fields.value",
            "replaceAllByValue",
            "replaceAllMask",
            "selectFields",
            "selectValuesType",
            "setEmptyStringAll",
            "valueTypes.mask",
            "valueTypes.name",
            "valueTypes.setEmptyString",
            "valueTypes.value");
  }
}
