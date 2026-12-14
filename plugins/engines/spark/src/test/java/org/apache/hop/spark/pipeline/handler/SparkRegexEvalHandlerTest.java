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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.regexeval.RegexEvalMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Regex evaluation as Spark's regexp_like gives Hop's matches, whole value, with Hop's flags. */
class SparkRegexEvalHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, false).add("text", DataTypes.StringType, true);

  private static final String[] TEXTS = {
    null, "", "abc", "abc12", "ABC12", "a", "b", "ab", "x\ny", "line1\nline2", " abc", "abc "
  };

  private static Object[] row(long i) {
    return new Object[] {i, TEXTS[(int) (i % TEXTS.length)]};
  }

  private static RegexEvalMeta meta(String script) {
    RegexEvalMeta meta = new RegexEvalMeta();
    meta.setScript(script);
    meta.setMatcher("text");
    meta.setResultFieldName("matched");
    return meta;
  }

  private static PipelineMeta regex(RegexEvalMeta meta) {
    return pipeline(
        injector("src", "id", "Integer", "text", "String"), transform("regex", "RegexEval", meta));
  }

  @Test
  void matchesAsHop() throws Exception {
    for (String script : new String[] {"[a-z]+\\d*", "a|b", "", ".*", "x.y", "line\\d$"}) {
      for (int flags = 0; flags < 8; flags++) {
        RegexEvalMeta meta = meta(script);
        meta.setCaseInsensitive((flags & 1) != 0);
        meta.setDotAllEnabled((flags & 2) != 0);
        meta.setMultiLine((flags & 4) != 0);
        assertSameRows(
            regex(meta),
            "regex",
            new SparkRegexEvalHandler(),
            rows(INPUT, 24, 2, SparkRegexEvalHandlerTest::row));
      }
    }
  }

  @Test
  void aReplacedResultFieldAsHop() throws Exception {
    RegexEvalMeta meta = meta("ab.*");
    meta.setResultFieldName("text");
    meta.setReplacingFields(true);
    assertSameRows(
        regex(meta),
        "regex",
        new SparkRegexEvalHandler(),
        rows(INPUT, 24, 2, SparkRegexEvalHandlerTest::row));
  }

  @Test
  void captureGroupsRunAsHop() throws Exception {
    NativeTransformHarness.spark();
    RegexEvalMeta meta = meta("([a-z]+)(\\d*)");
    meta.setAllowingCaptureGroups(true);
    PipelineMeta pipelineMeta = regex(meta);
    assertFalse(
        new SparkRegexEvalHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("regex"), new Variables()));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Regex evaluation",
        regex(meta("[a-z]+-\\d+")),
        "regex",
        new SparkRegexEvalHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, (i % 3 == 0 ? "X" : "value-") + i}),
        in -> in.withColumn("matched", col("text").rlike("^[a-z]+-\\d+$")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(regex(meta("[a-z]+\\d*")), "regex"),
            "regex",
            new SparkRegexEvalHandler(),
            rows(INPUT, 24, 2, SparkRegexEvalHandlerTest::row)));
  }

  @Test
  void aScriptThatDoesntWrapLeftToHop() throws Exception {
    // Wrapped to match the whole value, a quote without its end or a comment swallows the wrapping
    for (String script : new String[] {"abc\\Qd.f", "(?x)a b # comment", "a)|(b"}) {
      RegexEvalMeta meta = new RegexEvalMeta();
      meta.setScript(script);
      meta.setMatcher("text");
      meta.setResultFieldName("matched");
      PipelineMeta pipelineMeta =
          pipeline(
              injector("src", "id", "Integer", "text", "String"),
              transform("regex", "RegexEval", meta));
      assertFalse(
          new SparkRegexEvalHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("regex"), new Variables()),
          script);
    }
  }
}
