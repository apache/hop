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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertReadsOnce;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.run;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.runAll;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.GGroup;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta.GroupType;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Memory group by gives Hop's rows for every aggregate and field type, but for the values of Median
 * and Percentile, and for no input, with and without "always give back a row". It reads its input
 * once.
 */
class SparkMemoryGroupByHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("category", DataTypes.StringType, true)
          .add("amount", DataTypes.LongType, true);

  private static Object[] row(long i) {
    return new Object[] {"c" + (i % 3), i};
  }

  private static PipelineMeta group(boolean groupField, boolean oneRow) {
    MemoryGroupByMeta meta = new MemoryGroupByMeta();
    if (groupField) {
      meta.getGroups().add(new GGroup("category"));
    }
    meta.getAggregates().add(new GAggregate("n", "amount", GroupType.CountAll, null));
    meta.getAggregates().add(new GAggregate("total", "amount", GroupType.Sum, null));
    meta.setAlwaysGivingBackOneRow(oneRow);
    return pipeline(
        injector("src", "category", "String", "amount", "Integer"),
        transform("group", "MemoryGroupBy", meta));
  }

  @Test
  void noInputAsHop() throws Exception {
    for (boolean groupField : new boolean[] {false, true}) {
      for (boolean oneRow : new boolean[] {false, true}) {
        assertSameRows(
            group(groupField, oneRow),
            "group",
            new SparkMemoryGroupByHandler(),
            rows(INPUT, 0, 1, SparkMemoryGroupByHandlerTest::row));
      }
    }
  }

  /** Finding out whether there were rows doesn't run the transforms before this one again. */
  @Test
  void readsItsInputOnce() throws Exception {
    for (boolean groupField : new boolean[] {false, true}) {
      for (boolean oneRow : new boolean[] {false, true}) {
        assertReadsOnce(
            "group field " + groupField + ", always one row " + oneRow,
            rows(INPUT, 1000, 4, SparkMemoryGroupByHandlerTest::row),
            input ->
                runAll(
                    group(groupField, oneRow),
                    "group",
                    new SparkMemoryGroupByHandler(),
                    input,
                    new Variables()));
      }
    }
  }

  @Test
  void rowsWithoutAGroupFieldAsHop() throws Exception {
    for (boolean oneRow : new boolean[] {false, true}) {
      assertSameRows(
          group(false, oneRow),
          "group",
          new SparkMemoryGroupByHandler(),
          rows(INPUT, 10, 1, SparkMemoryGroupByHandlerTest::row));
    }
  }

  /**
   * Median and Percentile are Spark's own approximation. Next to a count of distinct values Spark
   * shuffles on those values first, and the rows of a group lose their order.
   */
  private static final Set<GroupType> SEPARATE =
      EnumSet.of(GroupType.None, GroupType.Median, GroupType.Percentile, GroupType.CountDistinct);

  private static final Set<GroupType> NUMERIC =
      EnumSet.of(GroupType.Sum, GroupType.Average, GroupType.StandardDeviation);

  private static final Set<GroupType> CONCATENATIONS =
      EnumSet.of(GroupType.ConcatComma, GroupType.ConcatString, GroupType.ConcatDistinct);

  private static Object[] values(Object... values) {
    return values;
  }

  static Stream<Arguments> fieldTypes() {
    return Stream.of(
        Arguments.of("String", DataTypes.StringType, values("b", "", "a", null, "b", "c", "")),
        Arguments.of("String", DataTypes.StringType, values("", "", "a", "", "b")),
        Arguments.of("String", DataTypes.StringType, values("10", "9", "", "2.5", null)),
        Arguments.of("Integer", DataTypes.LongType, values(1L, 2L, 2L, null, 10L, 4L)),
        Arguments.of("Integer", DataTypes.LongType, values(-1L, -2L, -2L)),
        Arguments.of("Number", DataTypes.DoubleType, values(1.5, 2.0, 2.0, null, 10.25, 4.0)),
        Arguments.of(
            "BigNumber",
            DataTypes.createDecimalType(38, 18),
            values(
                new BigDecimal("1.50"),
                new BigDecimal("2"),
                null,
                new BigDecimal("10.25"),
                new BigDecimal("4"))),
        Arguments.of(
            "Date",
            DataTypes.TimestampType,
            values(
                Timestamp.valueOf("2026-01-02 03:04:05.678"),
                null,
                Timestamp.valueOf("2025-01-02 00:00:00"),
                Timestamp.valueOf("2026-01-02 03:04:05.678"))),
        Arguments.of(
            "Timestamp",
            DataTypes.TimestampType,
            values(
                Timestamp.valueOf("2026-01-02 03:04:05"),
                null,
                Timestamp.valueOf("2025-01-02 00:00:00"))),
        Arguments.of("Boolean", DataTypes.BooleanType, values(true, false, null, true)));
  }

  private static Dataset<Row> input(DataType type, Object... values) throws Exception {
    Object[][] rows = new Object[2 * values.length][];
    for (int i = 0; i < values.length; i++) {
      rows[2 * i] = new Object[] {"values", values[i]};
      rows[2 * i + 1] = new Object[] {"nulls", null};
    }
    return rows(
        new StructType().add("k", DataTypes.StringType, true).add("v", type, true),
        rows.length,
        1,
        i -> rows[(int) i]);
  }

  private static PipelineMeta aggregate(
      String hopType, Consumer<IRowMeta> metadata, boolean grouped, GAggregate... aggregates) {
    MemoryGroupByMeta meta = new MemoryGroupByMeta();
    if (grouped) {
      meta.getGroups().add(new GGroup("k"));
    }
    meta.getAggregates().addAll(List.of(aggregates));
    return pipeline(
        injector("src", metadata, "k", "String", "v", hopType),
        transform("group", "MemoryGroupBy", meta));
  }

  private static GAggregate of(GroupType type, String value) {
    return new GAggregate(type.name(), "v", type, value);
  }

  private static void assertAsHop(PipelineMeta pipelineMeta, Dataset<Row> input) throws Exception {
    assertSameRowsFromInputs(
        pipelineMeta, "group", new SparkMemoryGroupByHandler(), Map.of("src", input), false);
  }

  @ParameterizedTest
  @MethodSource("fieldTypes")
  void everyAggregateAsHop(String hopType, DataType type, Object[] values) throws Exception {
    boolean text = "String".equals(hopType) && !"10".equals(values[0]);
    boolean date = DataTypes.TimestampType.equals(type);
    GAggregate[] aggregates =
        Stream.of(GroupType.values())
            .filter(t -> !SEPARATE.contains(t))
            .filter(t -> !text || !NUMERIC.contains(t))
            // Of milliseconds since 1970: the last digits differ
            .filter(t -> !date || t != GroupType.StandardDeviation)
            .map(t -> of(t, t == GroupType.ConcatString ? ";" : null))
            .toArray(GAggregate[]::new);
    for (boolean grouped : new boolean[] {true, false}) {
      assertAsHop(aggregate(hopType, fields -> {}, grouped, aggregates), input(type, values));
      assertAsHop(
          aggregate(hopType, fields -> {}, grouped, of(GroupType.CountDistinct, null)),
          input(type, values));
    }
  }

  @Test
  void standardDeviationOfADate() throws Exception {
    Row row =
        runNatively(
            aggregate("Date", f -> {}, false, of(GroupType.StandardDeviation, null)),
            input(DataTypes.TimestampType, new Timestamp(1000), new Timestamp(3000)),
            new Variables());
    assertEquals(1000.0, row.getDouble(0));
  }

  /** A value from the data where Hop calculates between two, always as a Number. */
  @Test
  void medianAndPercentileAreSparks() throws Exception {
    PipelineMeta integers =
        aggregate(
            "Integer", f -> {}, false, of(GroupType.Median, null), of(GroupType.Percentile, "75"));
    Row row = runNatively(integers, input(DataTypes.LongType, 1L, 2L, 4L, 10L), new Variables());
    assertEquals(2.0, row.getDouble(0));
    assertEquals(4.0, row.getDouble(1));

    row = runNatively(integers, input(DataTypes.LongType, null, null), new Variables());
    assertNull(row.get(0));

    row =
        runNatively(
            aggregate("Boolean", f -> {}, false, of(GroupType.Median, null)),
            input(DataTypes.BooleanType, true, true, false),
            new Variables());
    assertEquals(1.0, row.getDouble(0));
  }

  private static Row runNatively(
      PipelineMeta pipelineMeta, Dataset<Row> input, IVariables variables) throws Exception {
    return run(pipelineMeta, "group", new SparkMemoryGroupByHandler(), input, variables)
        .collectAsList()
        .get(0);
  }

  /** Null and an empty String are one group, values that only differ in spaces or case are not. */
  @Test
  void groupsAsHop() throws Exception {
    MemoryGroupByMeta meta = new MemoryGroupByMeta();
    meta.getGroups().add(new GGroup("v"));
    for (boolean counted : new boolean[] {false, true}) {
      if (counted) {
        meta.getAggregates().add(new GAggregate("n", null, GroupType.CountAny, null));
      }
      PipelineMeta pipelineMeta =
          pipeline(
              injector(
                  "src",
                  f -> f.getValueMeta(1).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                  "k",
                  "String",
                  "v",
                  "String"),
              transform("group", "MemoryGroupBy", meta));
      assertAsHop(pipelineMeta, input(DataTypes.StringType, null, "", "a", " a", "A", "a"));
    }
  }

  /** The result gets the name Hop gives it when a group has that name already. */
  @Test
  void aggregateWithTheNameOfAGroup() throws Exception {
    assertAsHop(
        aggregate("Integer", f -> {}, true, new GAggregate("k", "v", GroupType.Sum, null)),
        input(DataTypes.LongType, 1L, 2L));
  }

  @ParameterizedTest
  @EnumSource(
      value = GroupType.class,
      names = {"Minimum", "Maximum", "ConcatComma", "ConcatDistinct", "CountDistinct"})
  void trimmedPaddedAndCaselessFields(GroupType type) throws Exception {
    Object[] values = {"b", " c", "  a", "B", "d ", "", null};
    List<Consumer<IRowMeta>> settings =
        List.of(
            f -> f.getValueMeta(1).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
            f -> f.getValueMeta(1).setTrimType(IValueMeta.TRIM_TYPE_LEFT),
            f -> {
              f.getValueMeta(1).setLength(2);
              f.getValueMeta(1).setOutputPaddingEnabled(true);
            },
            f -> f.getValueMeta(1).setCaseInsensitive(true));
    for (Consumer<IRowMeta> setting : settings) {
      assertAsHop(
          aggregate("String", setting, true, of(type, null)), input(DataTypes.StringType, values));
    }
  }

  /** Minimum stays the smallest value after a descending sort, which Hop's own turns around. */
  @Test
  void descendingFieldKeepsItsMinimum() throws Exception {
    Row row =
        runNatively(
            aggregate(
                "String",
                f -> f.getValueMeta(1).setSortedDescending(true),
                false,
                of(GroupType.Minimum, null),
                of(GroupType.Maximum, null)),
            input(DataTypes.StringType, "b", "a", "c"),
            new Variables());
    assertEquals("a", row.getString(0));
    assertEquals("c", row.getString(1));
  }

  @Test
  void concatenatesWithTheMaskOfTheField() throws Exception {
    GAggregate[] concatenations =
        CONCATENATIONS.stream().map(t -> of(t, ";")).toArray(GAggregate[]::new);
    assertAsHop(
        aggregate(
            "Date", f -> f.getValueMeta(1).setConversionMask("dd-MM-yyyy"), true, concatenations),
        input(
            DataTypes.TimestampType,
            Timestamp.valueOf("2026-01-02 03:04:05"),
            Timestamp.valueOf("2025-12-31 00:00:00")));
    assertAsHop(
        aggregate("Number", f -> f.getValueMeta(1).setConversionMask("0.00"), true, concatenations),
        input(DataTypes.DoubleType, 10.0, 1.5, 2.0));
  }

  @Test
  void separatorFromAVariable() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("SEPARATOR", ";");
    assertSameRows(
        aggregate(
            "String",
            f -> {},
            false,
            of(GroupType.ConcatString, "${SEPARATOR}"),
            of(GroupType.ConcatDistinct, "$[2D]")),
        "group",
        new SparkMemoryGroupByHandler(),
        input(DataTypes.StringType, "b", "a", "c"),
        variables);
  }

  @Test
  void aggregationVariables() throws Exception {
    GAggregate[] aggregates =
        Stream.of(GroupType.values())
            .filter(t -> !SEPARATE.contains(t))
            .map(t -> of(t, null))
            .toArray(GAggregate[]::new);
    for (String variable :
        List.of(
            Const.HOP_AGGREGATION_ALL_NULLS_ARE_ZERO, Const.HOP_AGGREGATION_MIN_NULL_IS_VALUED)) {
      Variables variables = new Variables();
      variables.setVariable(variable, "Y");
      for (Object[] values : List.of(values(null, null), values(3L, null, 2L), values())) {
        PipelineMeta pipelineMeta = aggregate("Integer", f -> {}, false, aggregates);
        ((MemoryGroupByMeta) pipelineMeta.findTransform("group").getTransform())
            .setAlwaysGivingBackOneRow(true);
        assertSameRows(
            pipelineMeta,
            "group",
            new SparkMemoryGroupByHandler(),
            input(DataTypes.LongType, values),
            variables);
      }
    }
  }
}
