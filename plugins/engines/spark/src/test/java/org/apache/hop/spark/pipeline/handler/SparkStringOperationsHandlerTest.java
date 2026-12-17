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
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.initcap;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.upper;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.function.IntPredicate;
import java.util.regex.Pattern;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Digits;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.InitCap;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.LowerUpper;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.MaskXml;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Padding;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.RemoveSpecialChars;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.StringOperation;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimCharacters;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** String operations as Spark expressions give Hop's strings. */
class SparkStringOperationsHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("text", DataTypes.StringType, true);

  private static Object[] row(long i) {
    String[] texts = {
      "  Mixed Case  ", "\t tab\nline \u00a0", "", null, "   ", "a b\r\nc", "long value here"
    };
    return new Object[] {i, texts[(int) (i % texts.length)]};
  }

  private static StringOperation operation(
      String out,
      TrimType trim,
      LowerUpper lowerUpper,
      Padding padding,
      String padChar,
      String padLen,
      RemoveSpecialChars remove) {
    StringOperation operation = new StringOperation();
    operation.setFieldInStream("text");
    operation.setFieldOutStream(out);
    operation.setTrimType(trim);
    operation.setLowerUpper(lowerUpper);
    operation.setPaddingType(padding);
    operation.setPadChar(padChar);
    operation.setPadLen(padLen);
    operation.setRemoveSpecialChars(remove);
    return operation;
  }

  private static PipelineMeta operations(StringOperation... operations) {
    StringOperationsMeta meta = new StringOperationsMeta();
    for (StringOperation operation : operations) {
      meta.getOperations().add(operation);
    }
    return pipeline(
        injector("src", "id", "Integer", "text", "String"),
        transform("ops", "StringOperations", meta));
  }

  @Test
  void trimCasePaddingAndRemovalAsHop() throws Exception {
    assertSameRows(
        operations(
            operation(
                "left",
                TrimType.LEFT,
                LowerUpper.NONE,
                Padding.NONE,
                null,
                null,
                RemoveSpecialChars.NONE),
            operation(
                "right",
                TrimType.RIGHT,
                LowerUpper.UPPER,
                Padding.NONE,
                null,
                null,
                RemoveSpecialChars.NONE),
            operation(
                "both",
                TrimType.BOTH,
                LowerUpper.LOWER,
                Padding.LEFT,
                "*",
                "12",
                RemoveSpecialChars.NONE),
            operation(
                "padded",
                TrimType.NONE,
                LowerUpper.NONE,
                Padding.RIGHT,
                "-",
                "10",
                RemoveSpecialChars.NONE),
            operation(
                "nolines",
                TrimType.NONE,
                LowerUpper.NONE,
                Padding.NONE,
                null,
                null,
                RemoveSpecialChars.CRLF),
            operation(
                "nospaces",
                TrimType.BOTH,
                LowerUpper.NONE,
                Padding.NONE,
                null,
                null,
                RemoveSpecialChars.SPACE),
            operation(
                null,
                TrimType.BOTH,
                LowerUpper.UPPER,
                Padding.LEFT,
                "0",
                "5",
                RemoveSpecialChars.TAB)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(INPUT, 28, 4, SparkStringOperationsHandlerTest::row));
  }

  private static final StructType WORDS =
      new StructType().add("id", DataTypes.LongType, true).add("text", DataTypes.StringType, true);

  /** Every delimiter of init cap, characters with a title case of their own, digits of any kind. */
  private static Object[] word(long i) {
    String[] texts = {
      "hello_world-foo,bar:baz;qux end",
      "ALL CAPS here",
      "straße ǆungla ǉubav",
      "ქართული ენა",
      "a1b2\u0663c4",
      "x\uD835\uDFD9y 7",
      "-lead _ ,trail;",
      "",
      null,
      "   ",
      "émile zola \u00e9t\u00e9",
      "o'neil mcdonald-smith",
      "<a href=\"x\">&amp; 'q' &lt;b&gt; caf\u00e9</a>",
      "&quot;&#39;&nbsp;&copy;"
    };
    return new Object[] {i, texts[(int) (i % texts.length)]};
  }

  private static StringOperation with(String out, InitCap initCap, MaskXml maskXml, Digits digits) {
    StringOperation operation =
        operation(
            out, TrimType.NONE, LowerUpper.NONE, Padding.NONE, null, null, RemoveSpecialChars.NONE);
    operation.setInitCap(initCap);
    operation.setMaskXml(maskXml);
    operation.setDigits(digits);
    return operation;
  }

  /** Init cap after the trim, upper case and padding, as the transform orders them. */
  private static StringOperation initCapped() {
    StringOperation operation =
        operation(
            "trimmedcap",
            TrimType.BOTH,
            LowerUpper.UPPER,
            Padding.RIGHT,
            "x",
            "14",
            RemoveSpecialChars.SPACE);
    operation.setInitCap(InitCap.YES);
    return operation;
  }

  @Test
  void digitsAndCdataAsHop() throws Exception {
    StringOperation trimmed =
        operation(
            "trimmed",
            TrimType.BOTH,
            LowerUpper.UPPER,
            Padding.LEFT,
            "_",
            "12",
            RemoveSpecialChars.NONE);
    trimmed.setDigits(Digits.DIGITS_REMOVE);
    assertSameRows(
        operations(
            with("cdata", InitCap.NO, MaskXml.CDATA, Digits.NONE),
            with("digits", InitCap.NO, MaskXml.NONE, Digits.DIGITS_ONLY),
            with("nodigits", InitCap.NO, MaskXml.NONE, Digits.DIGITS_REMOVE),
            with("initcap", InitCap.YES, MaskXml.NONE, Digits.NONE),
            with("initcapcdata", InitCap.YES, MaskXml.CDATA, Digits.NONE),
            trimmed,
            initCapped()),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 36, 4, SparkStringOperationsHandlerTest::word));
  }

  @Test
  void escapesAndLongFillersAsHop() throws Exception {
    StringOperation filler =
        operation(
            "filled",
            TrimType.NONE,
            LowerUpper.NONE,
            Padding.LEFT,
            "ab",
            "9",
            RemoveSpecialChars.NONE);
    StringOperation rightFiller =
        operation(
            "rfilled",
            TrimType.NONE,
            LowerUpper.NONE,
            Padding.RIGHT,
            "xyz",
            "10",
            RemoveSpecialChars.NONE);
    assertSameRows(
        operations(
            with("xml", InitCap.NO, MaskXml.ESCAPE_XML, Digits.NONE),
            with("unxml", InitCap.NO, MaskXml.UNESCAPE_XML, Digits.NONE),
            with("html", InitCap.NO, MaskXml.ESCAPE_HTML, Digits.NONE),
            with("unhtml", InitCap.NO, MaskXml.UNESCAPE_HTML, Digits.NONE),
            with("sql", InitCap.NO, MaskXml.ESCAPE_SQL, Digits.NONE),
            filler,
            rightFiller),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 36, 4, SparkStringOperationsHandlerTest::word));
  }

  @Test
  void benchmarkEachNewStep() throws Exception {
    bench(
        "String operations, digits only",
        operations(with("out", InitCap.NO, MaskXml.NONE, Digits.DIGITS_ONLY)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 2_000_000, 4, SparkStringOperationsHandlerTest::word),
        in -> in.withColumn("out", regexp_replace(col("text"), "[^0-9]", "")));
    bench(
        "String operations, CDATA",
        operations(with("out", InitCap.NO, MaskXml.CDATA, Digits.NONE)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 2_000_000, 4, SparkStringOperationsHandlerTest::word),
        in -> in.withColumn("out", concat(lit("<![CDATA["), col("text"), lit("]]>"))));
  }

  @Test
  void benchmarkInitCap() throws Exception {
    bench(
        "String operations, init cap",
        operations(with("out", InitCap.YES, MaskXml.NONE, Digits.NONE)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 2_000_000, 4, SparkStringOperationsHandlerTest::word),
        in -> in.withColumn("out", initcap(col("text"))));
    bench(
        "String operations, escape HTML",
        operations(with("out", InitCap.NO, MaskXml.ESCAPE_HTML, Digits.NONE)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 2_000_000, 4, SparkStringOperationsHandlerTest::word),
        in -> in.withColumn("out", regexp_replace(col("text"), "<", "&lt;")));
    bench(
        "String operations, init cap with others",
        operations(
            with("cap", InitCap.YES, MaskXml.NONE, Digits.NONE),
            with("cdata", InitCap.NO, MaskXml.CDATA, Digits.NONE),
            with("digits", InitCap.NO, MaskXml.NONE, Digits.DIGITS_ONLY)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(WORDS, 2_000_000, 4, SparkStringOperationsHandlerTest::word),
        in ->
            in.withColumn("cap", initcap(col("text")))
                .withColumn("cdata", concat(lit("<![CDATA["), col("text"), lit("]]>")))
                .withColumn("digits", regexp_replace(col("text"), "[^0-9]", "")));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "String operations",
        operations(
            operation(
                "out",
                TrimType.BOTH,
                LowerUpper.UPPER,
                Padding.NONE,
                null,
                null,
                RemoveSpecialChars.NONE)),
        "ops",
        new SparkStringOperationsHandler(),
        rows(INPUT, 2_000_000, 4, SparkStringOperationsHandlerTest::row),
        in -> in.withColumn("out", upper(trim(col("text")))));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(
                operations(
                    operation(
                        "out",
                        TrimType.BOTH,
                        LowerUpper.UPPER,
                        Padding.NONE,
                        null,
                        null,
                        RemoveSpecialChars.NONE)),
                "ops"),
            "ops",
            new SparkStringOperationsHandler(),
            rows(INPUT, 28, 4, SparkStringOperationsHandlerTest::row)));
  }

  private static PipelineMeta caseOf(String out, LowerUpper lowerUpper) {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperation operation = new StringOperation();
    operation.setFieldInStream("text");
    operation.setFieldOutStream(out);
    operation.setLowerUpper(lowerUpper);
    meta.getOperations().add(operation);
    return pipeline(
        injector("src", "id", "Integer", "text", "String"),
        transform("ops", "StringOperations", meta));
  }

  @Test
  void anOutputFieldFromAVariable() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("OUT", "upper_text");
    assertSameRows(
        caseOf("${OUT}", LowerUpper.UPPER),
        "ops",
        new SparkStringOperationsHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("text", DataTypes.StringType, true),
            new Object[] {0L, "abc"},
            new Object[] {1L, null}),
        variables);
  }

  @Test
  void upperAndLowerCaseAsJava() throws Exception {
    // Java's case tables, not Spark's newer ones: U+A7CB, U+0264 and others differ
    Object[][] values = {
      {0L, "\uA7CB"},
      {1L, "\u0264"},
      {2L, "stra\u00dfe"},
      {3L, "\u01c6"},
      {4L, "\u0130"},
      {5L, "\u03a3A\u03a3"}
    };
    for (LowerUpper lowerUpper : new LowerUpper[] {LowerUpper.UPPER, LowerUpper.LOWER}) {
      assertSameRows(
          caseOf("out", lowerUpper),
          "ops",
          new SparkStringOperationsHandler(),
          rows(
              new StructType()
                  .add("id", DataTypes.LongType, true)
                  .add("text", DataTypes.StringType, true),
              values));
    }
  }

  /** Regular expression metacharacters, a pair outside the basic plane and plain characters. */
  private static final String AWKWARD = "]^-\\[0#.\uD83D\uDE00";

  /**
   * Each character class Spark trims with takes the code points the transform removes, and no
   * other, over every code point. Issue #10025.
   */
  @Test
  void trimmedCharactersMatchWhatTheTransformRemoves() {
    for (TrimCharacters characters : TrimCharacters.values()) {
      Pattern pattern =
          Pattern.compile(SparkStringOperationsHandler.trimmedCharacters(characters, AWKWARD));
      IntPredicate removes = characters.removes(AWKWARD);
      for (int c = 0; c <= Character.MAX_CODE_POINT; c++) {
        if (c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE) {
          continue;
        }
        assertEquals(
            removes.test(c),
            pattern.matcher(Character.toString(c)).matches(),
            characters + String.format(" U+%04X", c));
      }
    }
    assertEquals(null, SparkStringOperationsHandler.trimmedCharacters(TrimCharacters.CUSTOM, ""));
    assertEquals(
        SparkStringOperationsHandler.SPACE,
        SparkStringOperationsHandler.trimmedCharacters(null, AWKWARD));
  }

  private static Object[] padded(long i) {
    String[] texts = {
      "  \tx\t  ",
      "\u00a0 \tx\t \u3000",
      " \u00a0x\u2028\u202f",
      "\u001c x \r\n",
      "000120#",
      "#-#abc-#.",
      "]^x[-",
      "\uD83D\uDE00\uD83D\uDE00a\uD83D\uDE00",
      "",
      null,
      "   ",
      "0#0"
    };
    return new Object[] {i, texts[(int) (i % texts.length)]};
  }

  private static StringOperation trimming(
      String out, TrimType type, TrimCharacters characters, String custom) {
    StringOperation operation =
        operation(out, type, LowerUpper.NONE, Padding.NONE, null, null, RemoveSpecialChars.NONE);
    operation.setTrimCharacters(characters);
    operation.setTrimCustomCharacters(custom);
    return operation;
  }

  /** Every choice of trim characters gives Hop's rows, natively. Issue #10025. */
  @Test
  void trimCharactersAsHop() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("CHARS", "0#");
    assertSameRows(
        operations(
            trimming("spaces", TrimType.BOTH, TrimCharacters.SPACES, null),
            trimming("spacesleft", TrimType.LEFT, TrimCharacters.SPACES, null),
            trimming("nocontrol", TrimType.BOTH, TrimCharacters.WHITESPACE_NO_CONTROL, null),
            trimming("nocontrolright", TrimType.RIGHT, TrimCharacters.WHITESPACE_NO_CONTROL, null),
            trimming("custom", TrimType.BOTH, TrimCharacters.CUSTOM, AWKWARD),
            trimming("customleft", TrimType.LEFT, TrimCharacters.CUSTOM, "${CHARS}"),
            trimming("customnone", TrimType.BOTH, TrimCharacters.CUSTOM, ""),
            trimming("whitespace", TrimType.BOTH, TrimCharacters.WHITESPACE, "0"),
            trimming("older", TrimType.BOTH, null, null),
            trimming(null, TrimType.BOTH, TrimCharacters.CUSTOM, "0#-.")),
        "ops",
        new SparkStringOperationsHandler(),
        rows(INPUT, 48, 4, SparkStringOperationsHandlerTest::padded),
        variables);
  }
}
