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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsAndErrors;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.replacestring.ReplaceStringMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Replace in string as Spark's regexp_replace gives Hop's strings. */
class SparkReplaceStringHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("text", DataTypes.StringType, true);

  private static Object[] row(long i) {
    String[] texts = {
      "The cat sat on the Cat mat", "a.b.c a*b", "", null, "price $5 (net)", "catalog cat", "x\\y"
    };
    return new Object[] {i, texts[(int) (i % texts.length)]};
  }

  private static ReplaceStringMeta.RSField rule(
      String out,
      boolean regex,
      String search,
      String by,
      boolean caseSensitive,
      boolean wholeWord) {
    ReplaceStringMeta.RSField field = new ReplaceStringMeta.RSField();
    field.setFieldInStream("text");
    field.setFieldOutStream(out);
    field.setUsingRegEx(regex);
    field.setReplaceString(search);
    field.setReplaceByString(by);
    field.setCaseSensitive(caseSensitive);
    field.setReplacingWholeWord(wholeWord);
    return field;
  }

  private static PipelineMeta replace(ReplaceStringMeta.RSField... rules) {
    ReplaceStringMeta meta = new ReplaceStringMeta();
    for (ReplaceStringMeta.RSField rule : rules) {
      meta.getFields().add(rule);
    }
    return pipeline(
        injector("src", "id", "Integer", "text", "String"),
        transform("replace", "ReplaceString", meta));
  }

  @Test
  void literalsRegexCaseAndWholeWordsAsHop() throws Exception {
    ReplaceStringMeta.RSField empty = rule("emptied", false, "cat", null, true, false);
    empty.setSettingEmptyString(true);
    assertSameRows(
        replace(
            rule("literal", false, "a.b", "[\\1]", true, false),
            rule("regex", true, "(c)at", "$1og", true, false),
            rule("anycase", false, "cat", "dog", false, false),
            rule("words", false, "cat", "dog", true, true),
            empty,
            rule(null, false, "cat", "cow", false, false),
            rule("chained", true, "cow", "bull", true, false)),
        "replace",
        new SparkReplaceStringHandler(),
        rows(INPUT, 28, 4, SparkReplaceStringHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Replace in string",
        replace(rule("out", false, "cat", "dog", false, false)),
        "replace",
        new SparkReplaceStringHandler(),
        rows(INPUT, 2_000_000, 4, SparkReplaceStringHandlerTest::row),
        in -> in.withColumn("out", regexp_replace(col("text"), "(?i)cat", "dog")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(
                replace(
                    rule("regex", true, "(c)at", "$1og", true, false),
                    rule("anycase", false, "cat", "dog", false, false)),
                "replace"),
            "replace",
            new SparkReplaceStringHandler(),
            rows(INPUT, 28, 4, SparkReplaceStringHandlerTest::row)));
  }

  @Test
  void noSearchValueLeftToHop() throws Exception {
    // Hop looks for the text "null"
    for (boolean wholeWord : new boolean[] {false, true}) {
      ReplaceStringMeta meta = new ReplaceStringMeta();
      ReplaceStringMeta.RSField field = new ReplaceStringMeta.RSField();
      field.setFieldInStream("text");
      field.setFieldOutStream("out");
      field.setReplaceByString("X");
      field.setReplacingWholeWord(wholeWord);
      meta.getFields().add(field);
      PipelineMeta pipelineMeta =
          pipeline(
              injector("src", "id", "Integer", "text", "String"),
              transform("replace", "ReplaceString", meta));
      assertFalse(
          new SparkReplaceStringHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("replace"), new Variables()));
    }
  }
}
