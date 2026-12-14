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

import java.util.Map;
import java.util.TreeMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.setvaluefield.SetField;
import org.apache.hop.pipeline.transforms.setvaluefield.SetValueFieldMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;

/**
 * Set field value as Spark columns: a field gets the value of another, in the order of the
 * settings, so a later copy sees an earlier one. Settings Hop refuses (a missing field, two types)
 * run as Hop's transform, which fails as it does.
 */
public class SparkSetValueFieldHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop no row goes to it: Hop's transform copies values between fields of the same
   * type; other types stop it before the first row.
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
    for (SetField field :
        transformMeta(SetValueFieldMeta.class, transformMeta, pipelineMeta).getFields()) {
      IValueMeta target = input.searchValueMeta(variables.resolve(field.getFieldName()));
      String sourceName = variables.resolve(field.getReplaceByField());
      IValueMeta source = Utils.isEmpty(sourceName) ? null : input.searchValueMeta(sourceName);
      if (target == null || source == null || target.getType() != source.getType()) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    // In turn, as the transform copies them: a later field reads an earlier one's new value
    Map<String, Column> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (SetField field : context.meta(SetValueFieldMeta.class).getFields()) {
      String target = context.variables().resolve(field.getFieldName());
      String source = context.variables().resolve(field.getReplaceByField());
      columns.put(target, columns.getOrDefault(source, SparkHopColumns.col(source)));
    }
    return columns;
  }

  @Override
  protected String describe() {
    return "fields set from other fields with Spark columns";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SetValueFieldMeta.class)
        .read("fields.fieldName", "fields.replaceByField");
  }
}
