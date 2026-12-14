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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.getvariable.GetVariableMeta;

/**
 * Get variables after an input, as Spark literals: Hop's own transform resolves and converts the
 * variables once, on the driver. A variable that differs per partition (Internal.Transform.*, the
 * Spark partition) or a Get variables without input runs as Hop's transform.
 */
public class SparkGetVariableHandler extends SparkConstantHandler {

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    if (pipelineMeta.findPreviousTransforms(transformMeta, false).isEmpty()) {
      return false;
    }
    GetVariableMeta meta = transformMeta(GetVariableMeta.class, transformMeta, pipelineMeta);
    for (GetVariableMeta.FieldDefinition field : meta.getFieldDefinitions()) {
      String variable = field.getVariableString();
      if (variable != null
          && (variable.contains("Internal.Transform") || variable.contains("Internal.Spark"))) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected String describe() {
    return "variables added as literals";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(GetVariableMeta.class)
        .read("fieldDefinitions.variableString")
        .byHop(
            "fieldDefinitions.currency",
            "fieldDefinitions.decimal",
            "fieldDefinitions.fieldFormat",
            "fieldDefinitions.fieldLength",
            "fieldDefinitions.fieldName",
            "fieldDefinitions.fieldPrecision",
            "fieldDefinitions.fieldType",
            "fieldDefinitions.group",
            "fieldDefinitions.trimType");
  }
}
