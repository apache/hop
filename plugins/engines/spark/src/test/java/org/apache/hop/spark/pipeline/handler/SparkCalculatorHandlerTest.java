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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsLeftToHop;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.run;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.spark;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.expr;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.calculator.CalculationInput;
import org.apache.hop.pipeline.transforms.calculator.CalculationOutput;
import org.apache.hop.pipeline.transforms.calculator.CalculationType;
import org.apache.hop.pipeline.transforms.calculator.CalculatorMeta;
import org.apache.hop.pipeline.transforms.calculator.CalculatorMetaFunction;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Every calculation that runs as a Spark expression gives the values of Hop's transform. */
@Timeout(value = 8, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SparkCalculatorHandlerTest {

  /** Three fields of each type; b and c of an Integer are never 0, Hop stops on that too. */
  private static final String[] FIELDS = {
    "ia", "Integer", "ib", "Integer", "ic", "Integer",
    "na", "Number", "nb", "Number", "nc", "Number",
    "ba", "BigNumber", "bb", "BigNumber", "bc", "BigNumber",
    "da", "Date", "db", "Date", "dc", "Date",
    "sa", "String", "sb", "String", "sc", "String",
    "oa", "Boolean", "ob", "Boolean", "oc", "Boolean"
  };

  private static final StructType INPUT = schema();

  private static final boolean ALL = Boolean.getBoolean("hop.calculator.all");

  private static final Long[] INTEGERS = {
    7L, -7L, 1L, 2L, -1L, null, 100L, -250L, 12345L, 9_999_937L
  };

  /** Values every conversion has an answer for. */
  private static final Double[] NUMBERS = {
    1.5, -1.5, 2.5, -2.5, null, 0.6, 1.005, 123.456, -0.5, 0.1, 99999.995, 1234567.891
  };

  private static final Double[] EDGES = {
    0.0,
    -0.0,
    1.0,
    -1.0,
    null,
    Double.NaN,
    Double.POSITIVE_INFINITY,
    Double.NEGATIVE_INFINITY,
    1e300,
    -1e-300,
    4503599627370497.5,
    9007199254740993.0,
    0.49999999999999994,
    -0.2,
    1.5,
    -2.5
  };

  private static final String[] BIG_NUMBERS = {
    "1.5",
    "-1.5",
    "2.500",
    "-2.5",
    null,
    "7",
    "-12.005",
    "0.333333333333333333",
    "0.1",
    "1234.5678",
    "123456789.123456789"
  };

  private static final String[] DATES = {
    "2024-02-29 13:14:15.678",
    "2023-01-31 00:00:00",
    "2024-12-30 23:59:59.999",
    "2021-01-03 12:00:00",
    "2024-03-30 04:30:00",
    "2024-03-31 12:00:00",
    "2024-10-27 12:00:00.001",
    "2024-10-26 04:30:00",
    null,
    "1969-12-31 23:59:59.5",
    "1900-01-01 00:00:00",
    "2026-06-15 08:09:10",
    "2020-12-31 18:00:00"
  };

  private static final String[] TEXTS = {
    "Hello wORLD",
    "",
    null,
    "a\r\nb\tc\rd\ne",
    "abc123def45",
    "12345",
    "ß straße İı",
    "x😀y 𝟘 ٣",
    " padded ",
    "o'neil-smith a.b"
  };

  /** Texts that are numbers, for the conversions to them. */
  private static final String[] NUMBER_TEXTS = {"12", "7", null, "3", "1234", "0"};

  private static StructType schema() {
    StructType schema = new StructType();
    for (int i = 0; i < FIELDS.length; i += 2) {
      schema =
          schema.add(
              FIELDS[i],
              switch (FIELDS[i + 1]) {
                case "Integer" -> DataTypes.LongType;
                case "Number" -> DataTypes.DoubleType;
                case "BigNumber" -> DataTypes.createDecimalType(38, 18);
                case "Date" -> DataTypes.TimestampType;
                case "Boolean" -> DataTypes.BooleanType;
                default -> DataTypes.StringType;
              });
    }
    return schema;
  }

  private static Object[] row(long row, Double[] numbers, String[] texts) {
    Object[] values = new Object[INPUT.size()];
    for (int f = 0; f < 3; f++) {
      // Each field goes through its values at its own pace, for other combinations per row
      int i = (int) (row * (f + 1) + row / 16 * f + f);
      // Field a has all of them, b and c not the large ones at the end
      int last = f == 0 ? 0 : 2;
      values[f] = INTEGERS[i % (INTEGERS.length - last)];
      values[3 + f] = numbers[i % (numbers.length - 2 * last)];
      String big = BIG_NUMBERS[i % (BIG_NUMBERS.length - last)];
      values[6 + f] = big == null ? null : new BigDecimal(big);
      String date = DATES[i % DATES.length];
      values[9 + f] = date == null ? null : Timestamp.valueOf(date);
      values[12 + f] = texts[i % texts.length];
      values[15 + f] = i % 3 == 0 ? null : (Object) (i % 3 == 1);
    }
    return values;
  }

  private static Dataset<Row> input(Double[] numbers, String[] texts) throws Exception {
    return rows(INPUT, 96, 2, i -> row(i, numbers, texts));
  }

  private static CalculatorMetaFunction function(
      String name, CalculationType type, String a, String b, String c, String valueType) {
    return new CalculatorMetaFunction(
        name, type, a, b, c, valueType, -1, -1, null, null, null, null, false);
  }

  private static PipelineMeta calculator(List<CalculatorMetaFunction> functions) {
    CalculatorMeta meta = new CalculatorMeta();
    meta.setFunctions(functions);
    return pipeline(injector("src", FIELDS), transform("calc", "Calculator", meta));
  }

  private static PipelineMeta calculator(CalculatorMetaFunction... functions) {
    return calculator(List.of(functions));
  }

  private static boolean accepts(CalculatorMetaFunction... functions) throws Exception {
    PipelineMeta pipelineMeta = calculator(functions);
    return new SparkCalculatorHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("calc"), new Variables());
  }

  /**
   * Whether Hop stops on one of the values, such as a text that is no number. Finding each of those
   * with Spark takes minutes: -Dhop.calculator.all=true does, and checks that Spark stops too.
   */
  private static boolean stopsInHop(CalculatorMetaFunction function) throws Exception {
    IRowMeta inputMeta = new RowMeta();
    for (int i = 0; i < FIELDS.length; i += 2) {
      inputMeta.addValueMeta(ValueMetaFactory.createValueMeta(FIELDS[i], typeId(FIELDS[i + 1])));
    }
    String[] names = {function.getFieldA(), function.getFieldB(), function.getFieldC()};
    IValueMeta target = ValueMetaFactory.createValueMeta("r", typeId(function.getValueType()));
    for (int r = 0; r < 96; r++) {
      Object[] row = row(r, NUMBERS, TEXTS);
      IValueMeta[] metas = new IValueMeta[3];
      Object[] values = new Object[3];
      for (int i = 0; i < 3; i++) {
        if (names[i] != null) {
          int index = inputMeta.indexOfValue(names[i]);
          metas[i] = inputMeta.getValueMeta(index);
          values[i] = HopSparkRowConverter.toHopValue(metas[i], row[index]);
        }
      }
      try {
        CalculationOutput output =
            function
                .getCalcType()
                .calculation
                .calculate(
                    new CalculationInput(
                        metas[0], metas[1], metas[2], values[0], values[1], values[2], null, target,
                        null, false));
        target.convertData(ValueMetaFactory.createValueMeta("o", output.resultType), output.value);
      } catch (Exception e) {
        return true;
      }
    }
    return false;
  }

  private static int typeId(String type) {
    return ValueMetaFactory.getIdForValueMeta(type);
  }

  /** The calculation with every type of field it runs natively for. */
  private static List<CalculatorMetaFunction> natives(
      CalculationType type, String types, String valueType, boolean all) throws Exception {
    List<CalculatorMetaFunction> natives = new ArrayList<>();
    if (type == CalculationType.CONSTANT) {
      return natives;
    }
    int count = SparkCalculatorHandler.operandCount(type);
    for (char a : types.toCharArray()) {
      for (char b : count > 1 ? types.toCharArray() : new char[] {'-'}) {
        for (char c :
            count > 2
                ? new char[] {a, types.charAt(0), types.charAt(types.length() - 1)}
                : new char[] {'-'}) {
          if (type == CalculationType.DATE_WORKING_DIFF && (a != 'd' || b != 'd')) {
            // Hop counts day by day: a number as a date can be millions of years away
            continue;
          }
          if ((type == CalculationType.ROUND_2 || type == CalculationType.ROUND_STD_2)
              && b == 'd') {
            // A date is billions of decimals
            continue;
          }
          if (type == CalculationType.MULTIPLY && (a == 's' || b == 's')) {
            // Hop repeats a text that many times: see textTimesANumberAsHop
            continue;
          }
          CalculatorMetaFunction function =
              function(
                  "r_" + a + b + c,
                  type,
                  a + "a",
                  b == '-' ? null : b + "b",
                  c == '-' ? null : c + "c",
                  valueType);
          if (accepts(function) && (all || !stopsInHop(function))) {
            natives.add(function);
          }
        }
      }
    }
    return natives;
  }

  /** The differences with Hop's transform, or why it failed. */
  @SuppressWarnings("unchecked")
  private static List<String> differences(
      List<CalculatorMetaFunction> functions, Dataset<Row> input) {
    PipelineMeta pipelineMeta = calculator(functions);
    Object hop = rowsOrFailure(pipelineMeta, new SparkGenericTransformHandler(), input);
    Object spark = rowsOrFailure(pipelineMeta, new SparkCalculatorHandler(), input);
    if (hop instanceof String || spark instanceof String) {
      if (functions.size() > 1) {
        // Halve until the ones that stop are alone
        int half = functions.size() / 2;
        List<String> differences = new ArrayList<>(differences(functions.subList(0, half), input));
        differences.addAll(differences(functions.subList(half, functions.size()), input));
        return differences;
      }
      if (hop instanceof String && sameFailure(hop, spark)
          || "Date".equals(functions.get(0).getValueType()) && tooFarAway(spark)) {
        return List.of();
      }
      return List.of(describe(functions.get(0)) + " failed, Hop: " + hop + ", Spark: " + spark);
    }
    List<Row> hopRows = (List<Row>) hop;
    List<Row> sparkRows = (List<Row>) spark;
    List<String> differences = new ArrayList<>();
    for (int f = 0; f < functions.size(); f++) {
      int index = INPUT.size() + f;
      int count = 0;
      String first = "";
      for (int r = 0; r < hopRows.size(); r++) {
        Object expected = value(hopRows.get(r), index);
        Object actual = value(sparkRows.get(r), index);
        if (!Objects.equals(expected, actual) && count++ == 0) {
          first = "'" + expected + "' became '" + actual + "' for " + hopRows.get(r);
        }
      }
      if (count > 0) {
        differences.add(describe(functions.get(f)) + " " + count + " times: " + first);
      }
    }
    return differences;
  }

  /**
   * Both stop on the same: a division by zero, or a date plus a number. A number too large for
   * Spark's decimals can come before that, Hop's transform reads rows ahead.
   */
  private static boolean sameFailure(Object hop, Object spark) {
    return spark instanceof String text
        && !text.contains("ClassNotFound")
        && (text.split(":")[0].equals(hop.toString().split(":")[0])
            || text.contains("NUMERIC_VALUE_OUT_OF_RANGE"));
  }

  /** A large number as a Date is more microseconds than Spark's timestamps have room for. */
  private static boolean tooFarAway(Object spark) {
    return "java.lang.ArithmeticException: long overflow".equals(spark);
  }

  /** Spark keeps 18 decimals of a BigNumber, also from Hop's transform, when it stores the row. */
  private static Object value(Row row, int index) {
    Object value = row.get(index);
    return value instanceof BigDecimal big ? big.setScale(18, RoundingMode.HALF_UP) : value;
  }

  /** The rows, or why there are none. */
  private static Object rowsOrFailure(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler, Dataset<Row> input) {
    try {
      return calculated(pipelineMeta, handler, input);
    } catch (Exception e) {
      Throwable cause = e;
      while (cause.getCause() != null) {
        cause = cause.getCause();
      }
      return cause.toString();
    }
  }

  private static List<Row> calculated(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler, Dataset<Row> input)
      throws Exception {
    return run(pipelineMeta, "calc", handler, input, new Variables()).collectAsList();
  }

  private static String describe(CalculatorMetaFunction f) {
    return f.getCalcType()
        + "("
        + f.getFieldA()
        + ","
        + f.getFieldB()
        + ","
        + f.getFieldC()
        + ") as "
        + f.getValueType();
  }

  /** All calculations with fields of these types, as each of the types of a result. */
  private static void assertSame(
      Double[] numbers, String[] texts, String types, String... valueTypes) throws Exception {
    // One partition: both then stop on the same row
    Dataset<Row> input = input(numbers, texts).coalesce(1).cache();
    List<String> differences = new ArrayList<>();
    int compared = 0;
    for (String valueType : valueTypes) {
      List<CalculatorMetaFunction> functions = new ArrayList<>();
      for (CalculationType type : CalculationType.values()) {
        for (CalculatorMetaFunction function : natives(type, types, valueType, ALL)) {
          function.setFieldName("r" + functions.size());
          functions.add(function);
        }
      }
      compared += functions.size();
      for (int from = 0; from < functions.size(); from += 40) {
        differences.addAll(
            differences(functions.subList(from, Math.min(from + 40, functions.size())), input));
      }
    }
    input.unpersist();
    assertTrue(compared > 0);
    assertEquals("", String.join("\n", differences));
  }

  @Test
  void everyCalculationAndTypeAsHop() throws Exception {
    spark();
    assertSame(NUMBERS, TEXTS, "inbdso", "String");
    assertSame(NUMBERS, TEXTS, "inbdo", "None", "Date", "Boolean");
  }

  @Test
  void convertedToNumbersAsHop() throws Exception {
    spark();
    assertSame(NUMBERS, NUMBER_TEXTS, "inbd", "Integer", "Number", "BigNumber");
    assertSame(NUMBERS, NUMBER_TEXTS, "s", "Integer", "Number", "BigNumber");
  }

  @Test
  void numbersAtTheEdgesAsHop() throws Exception {
    spark();
    assertSame(EDGES, TEXTS, "n", "Number", "String");
  }

  /** The calculations that run natively for some type of fields; the others are Hop's. */
  @Test
  void theCalculationsThatRunNatively() throws Exception {
    spark();
    Set<CalculationType> hop = EnumSet.noneOf(CalculationType.class);
    for (CalculationType type : CalculationType.values()) {
      if (type != CalculationType.CONSTANT && natives(type, "inds", "String", true).isEmpty()) {
        hop.add(type);
      }
    }
    assertEquals(
        EnumSet.of(
            CalculationType.NONE,
            CalculationType.SUBSTITUTE_VARIABLE,
            CalculationType.ROUND_CUSTOM_1,
            CalculationType.ROUND_CUSTOM_2,
            CalculationType.CRC32,
            CalculationType.ADLER32,
            CalculationType.MD5,
            CalculationType.SHA1,
            CalculationType.SHA256,
            CalculationType.SHA384,
            CalculationType.SHA512,
            CalculationType.LOAD_FILE_CONTENT_BINARY,
            CalculationType.CHECK_XML_FILE_WELL_FORMED,
            CalculationType.GET_FILE_ENCODING),
        hop);
  }

  @Test
  void calculationsThatUseEachOtherAsHop() throws Exception {
    CalculatorMetaFunction removed =
        function("half", CalculationType.DIVIDE, "na", "two", null, "Number");
    removed.setRemovedFromResult(true);
    CalculatorMetaFunction two =
        function("two", CalculationType.CONSTANT, "2", null, null, "Number");
    two.setRemovedFromResult(true);
    assertSameRows(
        calculator(
            two,
            removed,
            function("doubled", CalculationType.ADD, "half", "NA", null, "Number"),
            function("rounded", CalculationType.ROUND_1, "HALF", null, null, "Integer"),
            function("again", CalculationType.ADD3, "rounded", "ia", "doubled", "BigNumber"),
            function("text", CalculationType.ADD, "sa", "rounded", null, "String"),
            function("big", CalculationType.ADD, "ba", "ib", null, "BigNumber"),
            function("bigger", CalculationType.ADD3, "big", "bb", "ia", "String"),
            function("length", CalculationType.STRING_LEN, "text", null, null, "Integer"),
            function("month", CalculationType.FIRST_DAY_OF_MONTH, "da", null, null, "Date"),
            function("next", CalculationType.ADD_MONTHS, "month", "ib", null, "Date"),
            function("days", CalculationType.DATE_DIFF, "next", "month", null, "Integer")),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS));
  }

  @Test
  void constantsAndMasksAsHop() throws Exception {
    List<CalculatorMetaFunction> functions = new ArrayList<>();
    functions.add(function("text", CalculationType.CONSTANT, " a b ", null, null, "String"));
    functions.add(function("integer", CalculationType.CONSTANT, "42", null, null, "Integer"));
    functions.add(function("big", CalculationType.CONSTANT, "1.25", null, null, "BigNumber"));
    functions.add(function("yes", CalculationType.CONSTANT, "Y", null, null, "Boolean"));
    functions.add(
        masked("day", CalculationType.CONSTANT, "31-12-2025", null, "Date", "dd-MM-yyyy"));
    functions.add(masked("number", CalculationType.CONSTANT, "1.234,5", null, "Number", "#,##0.0"));
    functions.add(masked("sum", CalculationType.ADD, "na", "nb", "String", "#,##0.00"));
    functions.add(masked("when", CalculationType.COPY_OF_FIELD, "da", null, "String", "yyyyMMdd"));
    functions.add(masked("first", CalculationType.NVL, "na", "nb", "String", "0.000"));
    functions.add(function("product", CalculationType.MULTIPLY, "ba", "big", null, "BigNumber"));
    assertSameRows(
        calculator(functions), "calc", new SparkCalculatorHandler(), input(NUMBERS, TEXTS));
  }

  private static CalculatorMetaFunction masked(
      String name, CalculationType type, String a, String b, String valueType, String mask) {
    return new CalculatorMetaFunction(
        name, type, a, b, null, valueType, -1, -1, mask, ",", ".", null, false);
  }

  @Test
  void theRootAsABigNumberAsHop() throws Exception {
    assertSameRows(
        calculator(
            function("x", CalculationType.SQUARE_ROOT, "na", null, null, "BigNumber"),
            function("y", CalculationType.SQUARE_ROOT, "ba", null, null, "BigNumber")),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS).filter("na >= 0 and ba >= 0"));
  }

  /** Hop's code between Spark expressions, each using the other's result. */
  @Test
  void hopCodeAndSparkExpressionsTogether() throws Exception {
    CalculatorMetaFunction hidden =
        function("code", CalculationType.SOUNDEX, "upper", null, null, "String");
    hidden.setRemovedFromResult(true);
    assertSameRows(
        calculator(
            function("upper", CalculationType.UPPER_CASE, "sa", null, null, "String"),
            hidden,
            function("both", CalculationType.ADD, "code", "ia", null, "String"),
            function("encoded", CalculationType.BASE64_ENCODE, "both", null, null, "String"),
            function("length", CalculationType.STRING_LEN, "encoded", null, null, "Integer"),
            function(
                "distance", CalculationType.LEVENSHTEIN_DISTANCE, "sa", "both", null, "Integer"),
            function("sum", CalculationType.ADD, "distance", "length", null, "Number")),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS));
  }

  /** These stop on most texts. */
  @Test
  void decodedAsHop() throws Exception {
    assertSameRows(
        calculator(
            function("base64", CalculationType.BASE64_ENCODE, "sa", null, null, "String"),
            function("text1", CalculationType.BASE64_DECODE, "base64", null, null, "String"),
            function("bytes", CalculationType.BASE64_DECODE, "base64", null, null, "Binary"),
            function("charhex", CalculationType.CHAR_TO_HEX_ENCODE, "sa", null, null, "String"),
            function("text2", CalculationType.HEX_TO_CHAR_DECODE, "charhex", null, null, "String"),
            function("hex", CalculationType.BYTE_TO_HEX_ENCODE, "sa", null, null, "String"),
            function("text3", CalculationType.HEX_TO_BYTE_DECODE, "hex", null, null, "String"),
            function("url", CalculationType.URL_ENCODE, "sa", null, null, "String"),
            function("text4", CalculationType.URL_DECODE, "url", null, null, "String"),
            function("xml", CalculationType.MASK_XML, "sa", null, null, "String"),
            function("text5", CalculationType.UNESCAPE_XML, "xml", null, null, "String"),
            function("html", CalculationType.ESCAPE_HTML, "sa", null, null, "String"),
            function("text6", CalculationType.UNESCAPE_HTML, "html", null, null, "String"),
            function("julian", CalculationType.DATE_TO_JDE_JULIAN, "da", null, null, "Integer"),
            function("day", CalculationType.JDE_JULIAN_TO_DATE, "julian", null, null, "Date"),
            function("time", CalculationType.CONSTANT, "12:34:56", null, null, "String"),
            function("format", CalculationType.CONSTANT, "HH:mm:ss", null, null, "String"),
            function("later", CalculationType.ADD_TIME_TO_DATE, "da", "time", "format", "Date"),
            function("doc", CalculationType.CONSTANT, "<a>b</a>", null, null, "String"),
            function("valid", CalculationType.CHECK_XML_WELL_FORMED, "doc", null, null, "Boolean")),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS));
  }

  @Test
  void hopCodeRunsOncePerRow() throws Exception {
    PipelineMeta pipelineMeta =
        calculator(
            function("a1", CalculationType.SOUNDEX, "sa", null, null, "String"),
            function("a2", CalculationType.BASE64_ENCODE, "a1", null, null, "String"),
            function("a3", CalculationType.LEVENSHTEIN_DISTANCE, "a1", "sb", null, "Integer"),
            function("a4", CalculationType.ADD, "a3", "a3", null, "Integer"));
    String plan =
        run(
                pipelineMeta,
                "calc",
                new SparkCalculatorHandler(),
                input(NUMBERS, TEXTS),
                new Variables())
            .queryExecution()
            .optimizedPlan()
            .toString();
    assertEquals(2, plan.split("UDF\\(", -1).length, plan);
  }

  @Test
  void textTimesANumberAsHop() throws Exception {
    assertSameRows(
        calculator(
            function("three", CalculationType.CONSTANT, "3", null, null, "Integer"),
            function("x", CalculationType.MULTIPLY, "sa", "three", null, "String"),
            function("y", CalculationType.MULTIPLY, "three", "sa", null, "String")),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS));
  }

  /** The trim type of a field works in what Hop makes text of, not in the functions on text. */
  @Test
  void aTrimTypeAsHop() throws Exception {
    CalculatorMeta meta = new CalculatorMeta();
    meta.setFunctions(
        List.of(
            function("added", CalculationType.ADD, "sa", "sb", null, "String"),
            function("first", CalculationType.NVL, "sa", "sb", null, "String"),
            function("copy", CalculationType.COPY_OF_FIELD, "sa", null, null, "String"),
            function("upper", CalculationType.UPPER_CASE, "sa", null, null, "String"),
            function("length", CalculationType.STRING_LEN, "sa", null, null, "Integer")));
    assertSameRows(
        pipeline(
            injector(
                "src",
                fields -> fields.searchValueMeta("sa").setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                FIELDS),
            transform("calc", "Calculator", meta)),
        "calc",
        new SparkCalculatorHandler(),
        input(NUMBERS, TEXTS));
  }

  /**
   * Every half hour of a year: days keep the time on the clock over a change to summer time, hours
   * don't. Only a day or month added that ends in the hour the clock skips or repeats can give
   * another time than Hop, so those start outside of it.
   */
  @Test
  void datesWhereTheClockChangesAsHop() throws Exception {
    SparkSession spark = spark();
    TimeZone zone = TimeZone.getDefault();
    String sessionZone = spark.conf().get("spark.sql.session.timeZone");
    try {
      for (String id : new String[] {"Europe/Brussels", "America/New_York", "UTC"}) {
        TimeZone.setDefault(TimeZone.getTimeZone(id));
        spark.conf().set("spark.sql.session.timeZone", id);
        Dataset<Row> input = rows(INPUT, 366 * 48, 4, SparkCalculatorHandlerTest::halfHour);
        List<CalculatorMetaFunction> moved = new ArrayList<>();
        List<CalculatorMetaFunction> others = new ArrayList<>();
        for (CalculationType type : CalculationType.values()) {
          for (CalculatorMetaFunction function : natives(type, "id", "None", ALL)) {
            if ("da".equals(function.getFieldA())
                && (function.getFieldB() == null
                    || function.getFieldB().equals("db") == bothDates(type))) {
              List<CalculatorMetaFunction> functions =
                  type == CalculationType.ADD_DAYS || type == CalculationType.ADD_MONTHS
                      ? moved
                      : others;
              function.setFieldName("r" + functions.size());
              functions.add(function);
            }
          }
        }
        assertEquals(2, moved.size());
        assertEquals("", String.join("\n", differences(others, input)), id);
        assertEquals(
            "", String.join("\n", differences(moved, input.filter("hour(da) not in (1, 2)"))), id);
      }
    } finally {
      TimeZone.setDefault(zone);
      spark.conf().set("spark.sql.session.timeZone", sessionZone);
    }
  }

  private static boolean bothDates(CalculationType type) {
    return type.name().startsWith("DATE_") || type == CalculationType.SUBTRACT;
  }

  private static Object[] halfHour(long i) {
    Object[] row = row(i, NUMBERS, TEXTS);
    long start = 1_704_067_200_000L;
    row[1] = i % 70 - 35;
    row[9] = new Timestamp(start + i * 1_800_000L);
    row[10] = new Timestamp(start + i * 7919 % (366 * 48) * 1_800_000L);
    return row;
  }

  @Test
  void datesInAnotherTimeZoneLeftToHop() throws Exception {
    SparkSession spark = spark();
    String zone = spark.conf().get("spark.sql.session.timeZone");
    try {
      spark.conf().set("spark.sql.session.timeZone", "Pacific/Apia");
      assertSameRowsLeftToHop(
          calculator(function("x", CalculationType.DAY_OF_MONTH, "da", null, null, "Integer")),
          "calc",
          new SparkCalculatorHandler(),
          input(NUMBERS, TEXTS));
    } finally {
      spark.conf().set("spark.sql.session.timeZone", zone);
    }
  }

  @Test
  void theMicrosecondsOfASparkSourceAreCut() throws Exception {
    Dataset<Row> input =
        input(NUMBERS, TEXTS).withColumn("da", expr("da + make_dt_interval(0, 0, 0, 0.000789)"));
    assertSameRows(
        calculator(
            function("copy", CalculationType.COPY_OF_FIELD, "da", null, null, "Date"),
            function("diff", CalculationType.DATE_DIFF_MSEC, "da", "db", null, "Integer"),
            function("moved", CalculationType.ADD_DAYS, "da", "ib", null, "Date"),
            function("minus", CalculationType.SUBTRACT, "da", "db", null, "Integer")),
        "calc",
        new SparkCalculatorHandler(),
        input);
  }

  @Test
  void theRestRunsAsHop() throws Exception {
    spark();
    CalculatorMetaFunction sum = function("x", CalculationType.ADD, "na", "nb", null, "Number");
    assertTrue(accepts(sum));
    // One calculation without a Spark expression takes the others along
    assertFalse(accepts(sum, function("y", CalculationType.SHA256, "sa", null, null, "String")));
    // Names: of a field that is there, of nothing, of a calculation further on, none
    assertFalse(accepts(function("NA", CalculationType.ADD, "na", "nb", null, "Number")));
    assertFalse(accepts(sum, sum));
    assertFalse(accepts(function("x", CalculationType.ADD, "na", "nope", null, "Number")));
    assertFalse(accepts(function("y", CalculationType.ADD, "x", "nb", null, "Number"), sum));
    assertFalse(accepts(function("x", CalculationType.ADD, "na", null, null, "Number")));
    assertFalse(accepts(function(null, CalculationType.ADD, "na", "nb", null, "Number")));
    // Types without a Spark expression: Hop's code in a Spark function
    assertTrue(accepts(function("x", CalculationType.MULTIPLY, "sa", "ib", null, "String")));
    assertTrue(accepts(function("x", CalculationType.ADD, "na", "sb", null, "Number")));
    assertFalse(accepts(function("x", CalculationType.CONSTANT, "abc", null, null, "Number")));
    // BigNumbers Hop has more digits of than Spark
    CalculatorMetaFunction third =
        function("x", CalculationType.DIVIDE, "ba", "bb", null, "BigNumber");
    assertTrue(accepts(third));
    assertTrue(accepts(function("x", CalculationType.DIVIDE, "ba", "bb", null, "String")));
    assertFalse(
        accepts(third, function("y", CalculationType.MULTIPLY, "x", "bb", null, "BigNumber")));
    assertFalse(accepts(third, function("y", CalculationType.ADD, "x", "bb", null, "String")));
    assertFalse(
        accepts(third, function("y", CalculationType.COPY_OF_FIELD, "x", null, null, "String")));
    assertTrue(accepts(function("x", CalculationType.ADD, "ba", "nb", null, "String")));
    // Without more decimals a BigNumber can be used again
    CalculatorMetaFunction exact =
        function("x", CalculationType.ADD, "ba", "ib", null, "BigNumber");
    assertTrue(accepts(exact, function("y", CalculationType.SUBTRACT, "x", "bb", null, "String")));
    assertFalse(
        accepts(exact, function("y", CalculationType.MULTIPLY, "x", "ib", null, "BigNumber")));
    // A constant is no such result
    assertTrue(
        accepts(
            function("two", CalculationType.CONSTANT, "2", null, null, "BigNumber"),
            function("y", CalculationType.MULTIPLY, "ba", "two", null, "BigNumber")));
    // A BigNumber made of a Number can have more decimals
    assertFalse(
        accepts(
            function("big", CalculationType.COPY_OF_FIELD, "na", null, null, "BigNumber"),
            function("y", CalculationType.ADD, "big", "ib", null, "BigNumber")));
  }

  @Test
  void benchmark() throws Exception {
    if (!NativeTransformHarness.benchmarking()) {
      return;
    }
    StructType schema =
        new StructType()
            .add("i", DataTypes.LongType)
            .add("n", DataTypes.DoubleType)
            .add("b", DataTypes.createDecimalType(38, 18))
            .add("d", DataTypes.TimestampType)
            .add("s", DataTypes.StringType);
    Dataset<Row> input =
        rows(
            schema,
            2_000_000,
            4,
            i ->
                new Object[] {
                  i + 1,
                  i / 7.0,
                  BigDecimal.valueOf(i, 2),
                  new Timestamp(1_600_000_000_000L + i * 60_000L),
                  "Value " + i
                });
    String[] fields = {"i", "Integer", "n", "Number", "b", "BigNumber", "d", "Date", "s", "String"};
    bench(
        "Calculator numbers",
        fields,
        input,
        function("a1", CalculationType.ADD, "n", "i", null, "Number"),
        function("a2", CalculationType.MULTIPLY, "a1", "n", null, "Number"),
        function("a3", CalculationType.PERCENT_1, "n", "a2", null, "Number"));
    bench(
        "Calculator dates",
        fields,
        input,
        function("a1", CalculationType.YEAR_OF_DATE, "d", null, null, "Integer"),
        function("a2", CalculationType.FIRST_DAY_OF_MONTH, "d", null, null, "Date"),
        function("a3", CalculationType.DATE_DIFF, "d", "a2", null, "Integer"));
    bench(
        "Calculator text",
        fields,
        input,
        function("a1", CalculationType.ADD, "s", "i", null, "String"),
        function("a2", CalculationType.UPPER_CASE, "a1", null, null, "String"),
        function("a3", CalculationType.STRING_LEN, "a2", null, null, "Integer"));
    bench(
        "Calculator 4 of Hop's",
        fields,
        input,
        function("a1", CalculationType.SOUNDEX, "s", null, null, "String"),
        function("a2", CalculationType.BASE64_ENCODE, "s", null, null, "String"),
        function("a3", CalculationType.URL_ENCODE, "s", null, null, "String"),
        function("a4", CalculationType.CHAR_TO_HEX_ENCODE, "s", null, null, "String"));
    bench(
        "Calculator round 2 places",
        fields,
        input,
        function("two", CalculationType.CONSTANT, "2", null, null, "Integer"),
        function("a1", CalculationType.ROUND_2, "n", "two", null, "Number"));
    bench(
        "Calculator BigNumber sum",
        fields,
        input,
        function("a1", CalculationType.ADD, "b", "i", null, "BigNumber"));
    bench(
        "Calculator BigNumber product",
        fields,
        input,
        function("a1", CalculationType.MULTIPLY, "b", "b", null, "BigNumber"));
    bench(
        "Calculator BigNumber 3 by Hop",
        fields,
        input,
        function("a1", CalculationType.MULTIPLY, "b", "b", null, "BigNumber"),
        function("a2", CalculationType.DIVIDE, "b", "i", null, "BigNumber"),
        function("a3", CalculationType.PERCENT_2, "b", "i", null, "BigNumber"));
  }

  private static void bench(
      String name, String[] fields, Dataset<Row> input, CalculatorMetaFunction... functions)
      throws Exception {
    CalculatorMeta meta = new CalculatorMeta();
    meta.setFunctions(List.of(functions));
    NativeTransformHarness.bench(
        name,
        pipeline(injector("src", fields), transform("calc", "Calculator", meta)),
        "calc",
        new SparkCalculatorHandler(),
        input);
  }
}
