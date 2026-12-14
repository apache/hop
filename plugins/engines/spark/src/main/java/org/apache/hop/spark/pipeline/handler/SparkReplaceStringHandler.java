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
import org.apache.hop.pipeline.transforms.replacestring.ReplaceStringMeta;
import org.apache.hop.pipeline.transforms.replacestring.ReplaceStringMeta.RSField;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Replace in string as Spark's regexp_replace, which is Java's Matcher.replaceAll as the transform
 * uses it: the pattern is built the way the transform builds it (literal, case insensitive, Unicode
 * classes and whole word as embedded flags and quotes), the replacement is escaped the way the
 * transform escapes it, and rules on the same field see the result of the rules before them.
 * Replacing by the value of another field, and fields that aren't plain untrimmed Strings, run as
 * Hop's transform.
 */
public class SparkReplaceStringHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop no row goes to it: Hop's transform only reads its fields as text, which can't
   * fail.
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
    for (RSField field :
        transformMeta(ReplaceStringMeta.class, transformMeta, pipelineMeta).getFields()) {
      IValueMeta valueMeta = input.searchValueMeta(field.getFieldInStream());
      if (valueMeta == null
          || !valueMeta.isString()
          || valueMeta.getTrimType() != IValueMeta.TRIM_TYPE_NONE
          || !Utils.isEmpty(field.getReplaceFieldByString())
          // Hop searches for "null" or fails
          || variables.resolve(field.getReplaceString()) == null) {
        return false;
      }
      try {
        Pattern.compile(pattern(field, variables));
      } catch (RuntimeException e) {
        // The transform fails on its first row: let it
        return false;
      }
    }
    return true;
  }

  /** As ReplaceString.buildPattern, with its flags inside the pattern. */
  static String pattern(RSField field, IVariables variables) {
    boolean literal = !field.isUsingRegEx();
    boolean wholeWord = field.isReplacingWholeWord();
    String pattern = Const.NVL(variables.resolve(field.getReplaceString()), "");
    StringBuilder flags = new StringBuilder();
    if (!field.isCaseSensitive()) {
      flags.append("(?i)");
    }
    if (field.isUnicode()) {
      flags.append("(?U)");
    }
    if (wholeWord) {
      if (literal) {
        pattern = "\\Q" + pattern + "\\E";
      }
      pattern = "\\b" + pattern + "\\b";
    } else if (literal) {
      pattern = Pattern.quote(pattern);
    }
    return flags + pattern;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Map<String, Column> current = new HashMap<>();
    Map<String, Column> columns = new HashMap<>();
    for (RSField field : context.meta(ReplaceStringMeta.class).getFields()) {
      String in = field.getFieldInStream();
      String out = context.variables().resolve(field.getFieldOutStream());
      String replacement =
          field.isSettingEmptyString()
              ? ""
              : Const.NVL(context.variables().resolve(field.getReplaceByString()), "")
                  .replace("\\", "\\\\");
      Column value =
          functions.regexp_replace(
              current.getOrDefault(in, SparkHopColumns.col(in)),
              functions.lit(pattern(field, context.variables())),
              functions.lit(replacement));
      if (Utils.isEmpty(out)) {
        // Later rules on this field see the result
        current.put(in, value);
        columns.put(in, value);
      } else {
        columns.put(out, value);
      }
    }
    return columns;
  }

  @Override
  protected String describe() {
    return "strings replaced with Spark's regexp_replace";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(ReplaceStringMeta.class)
        .read(
            "fields.caseSensitive",
            "fields.fieldInStream",
            "fields.fieldOutStream",
            "fields.replaceByString",
            "fields.replaceFieldByString",
            "fields.replaceString",
            "fields.replacingWholeWord",
            "fields.settingEmptyString",
            "fields.unicode",
            "fields.usingRegEx");
  }
}
