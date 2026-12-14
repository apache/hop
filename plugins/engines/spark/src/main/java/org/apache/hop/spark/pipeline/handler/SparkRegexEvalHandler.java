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
import org.apache.hop.pipeline.transforms.regexeval.RegexEvalMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Regex evaluation's result field as Spark's regexp_like, anchored as Matcher.matches(): Spark
 * matches with Java's regular expressions, so the flags and the syntax are Hop's. A null or empty
 * value doesn't match. Capture groups (Spark can't tell a group that matched nothing from one that
 * didn't take part, which Hop treats differently), canonical equivalence and comments in the
 * expression run as Hop's transform.
 */
public class SparkRegexEvalHandler extends SparkColumnTransformHandler {

  /**
   * With an error hop no row goes to it: Hop's transform only fails converting a capture group to
   * its field type, which this handler declines.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    RegexEvalMeta meta = transformMeta(RegexEvalMeta.class, transformMeta, pipelineMeta);
    if (meta.isAllowingCaptureGroups()
        || meta.isCanonicalEqualityEnabled()
        || meta.isCommentingEnabled()
        || Utils.isEmpty(variables.resolve(meta.getResultFieldName()))) {
      return false;
    }
    try {
      // The transform fails on a pattern that doesn't compile: let it. A pattern that quotes or
      // comments out the end (\Q without \E, # in (?x)) breaks the wrapped one: Hop matches it.
      Pattern.compile(options(meta) + script(meta, variables));
      Pattern.compile(wrapped(meta, variables));
    } catch (RuntimeException e) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IValueMeta matcher = input.searchValueMeta(meta.getMatcher());
    return matcher != null
        && matcher.isString()
        && matcher.getTrimType() == IValueMeta.TRIM_TYPE_NONE;
  }

  private static String script(RegexEvalMeta meta, IVariables variables) {
    String script = Const.NVL(meta.getScript(), "");
    return meta.isUsingVariables() ? variables.resolve(script) : script;
  }

  /** The transform's matches() as a find from the start: the script between \A and \z. */
  private static String wrapped(RegexEvalMeta meta, IVariables variables) {
    return options(meta) + "\\A(?:" + script(meta, variables) + ")\\z";
  }

  /** The transform's getRegexOptions(). */
  private static String options(RegexEvalMeta meta) {
    StringBuilder options = new StringBuilder();
    if (meta.isCaseInsensitive()) {
      options.append("(?i)");
    }
    if (meta.isDotAllEnabled()) {
      options.append("(?s)");
    }
    if (meta.isMultiLine()) {
      options.append("(?m)");
    }
    if (meta.isUnicode()) {
      options.append("(?u)");
    }
    if (meta.isUnixLineEndings()) {
      options.append("(?d)");
    }
    return options.toString();
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    RegexEvalMeta meta = context.meta(RegexEvalMeta.class);
    String pattern = wrapped(meta, context.variables());
    String matcher = meta.getMatcher();
    IValueMeta valueMeta = context.inputRowMeta().searchValueMeta(matcher);
    Column value = SparkHopColumns.col(matcher);
    Column matches =
        functions
            .when(SparkHopColumns.isNull(value, valueMeta), functions.lit(false))
            .otherwise(functions.regexp_like(value, functions.lit(pattern)));
    Map<String, Column> columns = new HashMap<>();
    columns.put(context.variables().resolve(meta.getResultFieldName()), matches);
    return columns;
  }

  @Override
  protected String describe() {
    return "values matched with Spark's regexp_like";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(RegexEvalMeta.class)
        .read(
            "allowingCaptureGroups",
            "canonicalEqualityEnabled",
            "caseInsensitive",
            "commentingEnabled",
            "dotAllEnabled",
            "matcher",
            "multiLine",
            "resultFieldName",
            "script",
            "unicode",
            "unixLineEndings",
            "usingVariables")
        // Only with capture groups, which run as Hop's transform
        .declined(
            "replacingFields",
            "regexFields.fieldCurrency",
            "regexFields.fieldDecimal",
            "regexFields.fieldFormat",
            "regexFields.fieldGroup",
            "regexFields.fieldIfNull",
            "regexFields.fieldLength",
            "regexFields.fieldName",
            "regexFields.fieldNullIf",
            "regexFields.fieldPrecision",
            "regexFields.fieldTrimType",
            "regexFields.fieldType");
  }
}
