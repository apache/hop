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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The native Memory group by on Beam gives the local engine's results. */
class GroupByTransformTest {

  private static final List<Object[]> OUTPUT = new CopyOnWriteArrayList<>();

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void clear() {
    OUTPUT.clear();
  }

  private static IRowMeta rowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("k"));
    rowMeta.addValueMeta(new ValueMetaInteger("v"));
    rowMeta.addValueMeta(new ValueMetaString("s"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("b"));
    return rowMeta;
  }

  /** Collects the output rows. */
  static class Collect extends DoFn<HopRow, Void> {
    @ProcessElement
    public void processElement(ProcessContext context) {
      OUTPUT.add(context.element().getRow());
    }
  }

  private static List<Object[]> run(
      String[] groupFields, String[] subjects, String[] aggregations, Object[]... rows) {
    return run(false, groupFields, subjects, aggregations, rows);
  }

  private static List<Object[]> run(
      boolean alwaysGivingBackOneRow,
      String[] groupFields,
      String[] subjects,
      String[] aggregations,
      Object[]... rows) {
    List<HopRow> input = new ArrayList<>();
    for (Object[] row : rows) {
      input.add(new HopRow(row));
    }
    Pipeline pipeline = Pipeline.create();
    pipeline
        .apply(Create.of(input).withCoder(new HopRowCoder()))
        .apply(
            new GroupByTransform(
                "group",
                JsonRowMeta.toJson(rowMeta()),
                groupFields,
                subjects,
                aggregations,
                new String[0],
                alwaysGivingBackOneRow))
        .apply(ParDo.of(new Collect()));
    pipeline.run().waitUntilFinish();
    List<Object[]> output = new ArrayList<>();
    for (Object[] row : OUTPUT) {
      // Hop rows have room for more values than they hold
      output.add(Arrays.copyOf(row, groupFields.length + subjects.length));
    }
    output.sort(Comparator.comparing(row -> String.valueOf(row[0])));
    return output;
  }

  /** A null after a value in a group used to fail the whole job with a NullPointerException. */
  @Test
  void sumSkipsNulls() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"v"},
            new String[] {"SUM"},
            new Object[] {"a", 1L, "x"},
            new Object[] {"a", null, "x"},
            new Object[] {"a", 2L, "x"},
            new Object[] {"b", null, "x"});

    assertEquals("[[a, 3], [b, null]]", text(output));
  }

  /** A null after a value used to become the minimum. */
  @Test
  void minAndMaxSkipNulls() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"v", "v"},
            new String[] {"MIN", "MAX"},
            new Object[] {"a", 5L, "x"},
            new Object[] {"a", null, "x"},
            new Object[] {"a", 3L, "x"},
            new Object[] {"a", null, "x"});

    assertEquals("[[a, 3, 5]]", text(output));
  }

  /** An empty string is null in Hop, so Count all doesn't count it. */
  @Test
  void countAllCountsValuesThatAreNotNull() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"s"},
            new String[] {"COUNT_ALL"},
            new Object[] {"a", 1L, "x"},
            new Object[] {"a", 1L, ""},
            new Object[] {"a", 1L, null},
            new Object[] {"b", 1L, null});

    assertEquals("[[a, 1], [b, 0]]", text(output));
  }

  /** An average of only nulls used to fail the job; it is null, as on the local engine. */
  @Test
  void averageOfOnlyNullsIsNull() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"v"},
            new String[] {"AVERAGE"},
            new Object[] {"a", 2L, "x"},
            new Object[] {"a", null, "x"},
            new Object[] {"a", 4L, "x"},
            new Object[] {"b", null, "x"});

    assertEquals("[[a, 3], [b, null]]", text(output));
  }

  /** Without group fields all rows are one group, as on the local engine. */
  @Test
  void withoutGroupFieldsAllRowsAreOneGroup() {
    List<Object[]> output =
        run(
            new String[0],
            new String[] {"v", "v"},
            new String[] {"SUM", "COUNT_ALL"},
            new Object[] {"a", 1L, "x"},
            new Object[] {"b", 2L, "x"},
            new Object[] {"c", null, "x"});

    assertEquals("[[3, 2]]", text(output));
  }

  /** Big numbers used to fail the job from the second row of a group on. */
  @Test
  void bigNumbersAreSummedAndAveraged() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"b", "b"},
            new String[] {"SUM", "AVERAGE"},
            new Object[] {"a", 1L, "x", new BigDecimal("0.50")},
            new Object[] {"a", 1L, "x", new BigDecimal("0.25")},
            new Object[] {"a", 1L, "x", new BigDecimal("0.25")});

    assertEquals(0, new BigDecimal("1").compareTo((BigDecimal) output.get(0)[1]));
    // A third has no end: the average is rounded, as on the local engine
    BigDecimal average = (BigDecimal) output.get(0)[2];
    assertEquals(0.333, average.doubleValue(), 0.05);
  }

  /** Text is summed as numbers, not put one after the other. */
  @Test
  void textIsSummedAsNumbers() {
    List<Object[]> output =
        run(
            new String[] {"k"},
            new String[] {"s", "s"},
            new String[] {"SUM", "AVERAGE"},
            new Object[] {"a", 1L, "1"},
            new Object[] {"a", 1L, null},
            new Object[] {"a", 1L, "2"});

    assertEquals("[[a, 3.0, 1.5]]", text(output));
  }

  private static String text(List<Object[]> rows) {
    List<String> lines = new ArrayList<>();
    for (Object[] row : rows) {
      lines.add(Arrays.toString(row));
    }
    return lines.toString();
  }

  /** Without group fields, an empty input gives one row: 0 for Count all, null otherwise. */
  @Test
  void anEmptyInputGivesOneRowWhenAskedWithoutGroupFields() {
    List<Object[]> output =
        run(
            true,
            new String[0],
            new String[] {"v", "v", "b"},
            new String[] {"COUNT_ALL", "SUM", "AVERAGE"});

    assertEquals("[[0, null, null]]", text(output));
  }

  /** With group fields the local engine gives the same row, with null group values. */
  @Test
  void anEmptyInputGivesOneRowWhenAskedWithGroupFields() {
    List<Object[]> output =
        run(true, new String[] {"k"}, new String[] {"v", "v"}, new String[] {"MIN", "COUNT_ALL"});

    assertEquals("[[null, null, 0]]", text(output));
  }

  @Test
  void anEmptyInputGivesNoRowWhenNotAsked() {
    List<Object[]> output = run(new String[0], new String[] {"v"}, new String[] {"COUNT_ALL"});

    assertEquals("[]", text(output));
  }

  /** The row for an empty input is not added when there are groups. */
  @Test
  void anInputWithRowsGetsNoExtraRowWhenAsked() {
    List<Object[]> output =
        run(
            true,
            new String[] {"k"},
            new String[] {"v"},
            new String[] {"COUNT_ALL"},
            new Object[] {"a", 1L, "x", null},
            new Object[] {"b", 2L, "x", null});

    assertEquals("[[a, 1], [b, 1]]", text(output));
  }
}
