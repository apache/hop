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
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.constant.ConstantMeta;
import org.apache.spark.sql.Column;

/**
 * Add constants as Spark literals. Hop's own transform computes the constants once, on the driver
 * (types, masks, decimal and grouping symbols, empty strings as Hop converts them); every row then
 * gets them as columns, without a Hop row conversion.
 */
public class SparkConstantHandler extends SparkColumnTransformHandler {

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    return constants(context, constantFields(context));
  }

  /** The fields Hop computes once: here the fields the transform adds. */
  protected List<String> constantFields(Context context) throws HopException {
    List<String> added = new ArrayList<>();
    for (IValueMeta valueMeta : context.outputRowMeta().getValueMetaList()) {
      if (context.inputRowMeta().indexOfValue(valueMeta.getName()) < 0) {
        added.add(valueMeta.getName());
      }
    }
    return added;
  }

  @Override
  protected String describe() {
    return "constants added as literals";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(ConstantMeta.class)
        // Hop's transform gives the constants once, on the driver
        .byHop(
            "fields.currency",
            "fields.decimal",
            "fields.emptyString",
            "fields.fieldFormat",
            "fields.fieldLength",
            "fields.fieldName",
            "fields.fieldPrecision",
            "fields.fieldType",
            "fields.group",
            "fields.value");
  }
}
