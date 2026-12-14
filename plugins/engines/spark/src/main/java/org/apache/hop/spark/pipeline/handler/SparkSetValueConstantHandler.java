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
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.transforms.setvalueconstant.SetValueConstantMeta;

/**
 * Set field value to a constant as Spark literals: Hop's own transform converts the values once, on
 * the driver, to the types of the fields it sets (mask, empty string, variables); every row then
 * gets them as columns.
 */
public class SparkSetValueConstantHandler extends SparkConstantHandler {

  /**
   * With an error hop no row goes to it: Hop's transform converts the same constants for every row:
   * they fail for every row or for none, and the values are worked out once before the run.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected List<String> constantFields(Context context) throws HopException {
    List<String> fields = new ArrayList<>();
    for (SetValueConstantMeta.Field field : context.meta(SetValueConstantMeta.class).getFields()) {
      String name = field.getFieldName();
      if (name != null && !name.isEmpty()) {
        fields.add(name);
      }
    }
    return fields;
  }

  @Override
  protected String describe() {
    return "fields set to constants as literals";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SetValueConstantMeta.class)
        .read("fields.fieldName")
        // Hop's transform gives the values once, on the driver
        .byHop("fields.emptyString", "fields.replaceMask", "fields.replaceValue", "usingVariables");
  }
}
