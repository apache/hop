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
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.numberrange.NumberRangeMeta;
import org.apache.hop.pipeline.transforms.numberrange.NumberRangeRule;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Number range as Spark expressions: the labels of every rule with {@code lower <= value < upper},
 * comma separated, or the fall-back value when none matches or the value is null. A rule with an
 * empty label (which Hop joins without a comma at the start) and inputs that aren't numbers run as
 * Hop's transform.
 */
public class SparkNumberRangeHandler extends SparkColumnTransformHandler {

  private record Rule(double lower, double upper, String label) {}

  /**
   * With an error hop no row goes to it: Hop's transform reads a number; this handler only takes a
   * numeric field, which reads without a conversion.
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
    NumberRangeMeta meta = transformMeta(NumberRangeMeta.class, transformMeta, pipelineMeta);
    IValueMeta valueMeta = input.searchValueMeta(meta.getInputField());
    if (valueMeta == null || !valueMeta.isNumeric()) {
      return false;
    }
    try {
      for (Rule rule : rules(meta)) {
        if (rule.label() != null && rule.label().isEmpty()
            || Double.isNaN(rule.lower())
            || Double.isNaN(rule.upper())) {
          // Hop never matches a NaN bound, Spark orders NaN above every number
          return false;
        }
      }
    } catch (NumberFormatException e) {
      // Hop refuses bounds that aren't numbers
      return false;
    }
    return true;
  }

  /** As NumberRangeRule.init: an empty bound is the lowest or highest double. */
  private static List<Rule> rules(NumberRangeMeta meta) {
    List<Rule> rules = new ArrayList<>();
    for (NumberRangeRule rule : meta.getRules()) {
      String lower = rule.getLowerBound();
      String upper = rule.getUpperBound();
      rules.add(
          new Rule(
              Utils.isEmpty(lower) ? -Double.MAX_VALUE : Double.parseDouble(lower),
              Utils.isEmpty(upper) ? Double.MAX_VALUE : Double.parseDouble(upper),
              rule.getValue()));
    }
    return rules;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    NumberRangeMeta meta = context.meta(NumberRangeMeta.class);
    Column value = SparkHopColumns.col(meta.getInputField()).cast("double");
    List<Column> matches = new ArrayList<>();
    for (Rule rule : rules(meta)) {
      if (rule.label() == null) {
        continue;
      }
      matches.add(
          functions.when(
              value.geq(rule.lower()).and(value.lt(rule.upper())), functions.lit(rule.label())));
    }
    Column fallBack = functions.lit(meta.getFallBackValue()).cast("string");
    Column joined =
        matches.isEmpty()
            ? functions.lit("")
            : functions.concat_ws(",", matches.toArray(new Column[0]));
    Column result =
        functions.when(value.isNull().or(joined.equalTo("")), fallBack).otherwise(joined);
    return Map.of(meta.getOutputField(), result);
  }

  @Override
  protected String describe() {
    return "ranges with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(NumberRangeMeta.class)
        .read(
            "fallBackValue",
            "inputField",
            "outputField",
            "rules.lowerBound",
            "rules.upperBound",
            "rules.value");
  }
}
