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
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.coalesce.CoalesceField;
import org.apache.hop.pipeline.transforms.coalesce.CoalesceMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Coalesce as Spark's coalesce: the first input field that isn't null (an empty binary is null, and
 * with "empty strings are nulls" an empty string too). Only when every input field already has the
 * output type: a conversion between types is Hop's formatting, so then the transform runs as Hop's
 * own.
 */
public class SparkCoalesceHandler extends SparkColumnTransformHandler {

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    CoalesceMeta meta = transformMeta(CoalesceMeta.class, transformMeta, pipelineMeta);
    for (CoalesceField field : meta.getFields()) {
      IValueMeta target = output.searchValueMeta(variables.resolve(field.getName()));
      if (target == null) {
        return false;
      }
      for (String name : inputs(field)) {
        IValueMeta source = input.searchValueMeta(name);
        if (source == null
            || source.getType() != target.getType()
            || source.getStorageType() != IValueMeta.STORAGE_TYPE_NORMAL
            || !copiedAsItIs(source)) {
          return false;
        }
      }
    }
    return true;
  }

  /**
   * Whether Hop's convertData into a field of the same type gives the value as it is: a String
   * without a trim type and the basic types. JSON, UUID or Internet address values convert their
   * own way.
   */
  private static boolean copiedAsItIs(IValueMeta source) {
    return switch (source.getType()) {
      case IValueMeta.TYPE_STRING -> source.getTrimType() == IValueMeta.TRIM_TYPE_NONE;
      case IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE,
          IValueMeta.TYPE_TIMESTAMP,
          IValueMeta.TYPE_BINARY ->
          true;
      default -> false;
    };
  }

  /** As CoalesceField: the input fields, comma separated. */
  private static List<String> inputs(CoalesceField field) {
    List<String> names = new ArrayList<>();
    String text = field.getInputFields();
    if (text != null) {
      for (String name : CoalesceField.splitFieldNames(text)) {
        if (!name.isEmpty()) {
          names.add(name);
        }
      }
    }
    return names;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    CoalesceMeta meta = context.meta(CoalesceMeta.class);
    boolean emptyIsNull = meta.isTreatEmptyStringsAsNulls();
    Map<String, Column> columns = new HashMap<>();
    for (CoalesceField field : meta.getFields()) {
      String name = context.variables().resolve(field.getName());
      List<Column> candidates = new ArrayList<>();
      for (String input : inputs(field)) {
        IValueMeta valueMeta = context.inputRowMeta().searchValueMeta(input);
        Column column = SparkHopColumns.col(input);
        if (valueMeta.isBinary()) {
          column = functions.when(functions.length(column).equalTo(0), null).otherwise(column);
        } else if (emptyIsNull && valueMeta.isString()) {
          column = functions.when(column.equalTo(""), null).otherwise(column);
        }
        candidates.add(column);
      }
      IValueMeta target = context.outputRowMeta().searchValueMeta(name);
      columns.put(
          name,
          candidates.isEmpty()
              ? SparkHopColumns.literal(target, null)
              : functions.coalesce(candidates.toArray(new Column[0])));
    }
    return columns;
  }

  @Override
  protected String describe() {
    return "the first value that isn't null, with Spark's coalesce";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(CoalesceMeta.class)
        .read("fields.inputFields", "fields.name", "treatEmptyStringsAsNulls")
        .outputFields("fields.removeFields", "fields.type");
  }
}
