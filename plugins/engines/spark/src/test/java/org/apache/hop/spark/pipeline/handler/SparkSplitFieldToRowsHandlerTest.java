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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.posexplode;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.function.Consumer;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.splitfieldtorows.SplitFieldToRowsMeta;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Split field to rows as Spark's split and posexplode gives Hop's rows. */
class SparkSplitFieldToRowsHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("list", DataTypes.StringType, true);

  private static Object[] row(long i) {
    String[] lists = {"a.b.c", ".x..y.", "", null, "one", "p;q|r.s"};
    return new Object[] {i, lists[(int) (i % lists.length)]};
  }

  private static PipelineMeta split(
      String delimiter, boolean regex, boolean exclude, boolean rowNumber) {
    SplitFieldToRowsMeta meta = new SplitFieldToRowsMeta();
    meta.setSplitField("list");
    meta.setDelimiter(delimiter);
    meta.setIsDelimiterRegex(regex);
    meta.setNewFieldname("item");
    meta.setExcludeSplitField(exclude);
    meta.setIncludeRowNumber(rowNumber);
    meta.setRowNumberField("item_nr");
    meta.setResetRowNumber(true);
    return pipeline(
        injector("src", "id", "Integer", "list", "String"),
        transform("split", "SplitFieldToRows3", meta));
  }

  @Test
  void literalAndRegexDelimitersAsHop() throws Exception {
    assertSameRows(
        split(".", false, false, true),
        "split",
        new SparkSplitFieldToRowsHandler(),
        rows(INPUT, 24, 4, SparkSplitFieldToRowsHandlerTest::row));
    assertSameRows(
        split("[;|.]", true, true, false),
        "split",
        new SparkSplitFieldToRowsHandler(),
        rows(INPUT, 24, 4, SparkSplitFieldToRowsHandlerTest::row));
  }

  @Test
  void otherDelimitersAsHop() throws Exception {
    for (String delimiter : new String[] {"", "..", "\\E", "x"}) {
      assertSameRows(
          split(delimiter, false, false, true),
          "split",
          new SparkSplitFieldToRowsHandler(),
          rows(INPUT, 24, 4, SparkSplitFieldToRowsHandlerTest::row));
    }
    for (String delimiter : new String[] {"[.]*", "(?i)X", "^", "$", "\\s|;"}) {
      assertSameRows(
          split(delimiter, true, false, true),
          "split",
          new SparkSplitFieldToRowsHandler(),
          rows(INPUT, 24, 4, SparkSplitFieldToRowsHandlerTest::row));
    }
  }

  @Test
  void whatStaysHop() throws Exception {
    NativeTransformHarness.spark();
    assertTrue(accepts(split(";", false, false, true)));
    assertFalse(accepts(split("", true, false, true)));
    assertFalse(accepts(split("[", true, false, true)));
    assertFalse(accepts(split("${Internal.Transform.CopyNr}", false, false, true)));
    PipelineMeta running = split(";", false, false, true);
    meta(running).setResetRowNumber(false);
    assertFalse(accepts(running));
    PipelineMeta unnamed = split(";", false, false, true);
    meta(unnamed).setRowNumberField("");
    assertFalse(accepts(unnamed));
    PipelineMeta enclosed = split(";", false, false, true);
    meta(enclosed).setEnclosure("'");
    assertFalse(accepts(enclosed));
    // An enclosure does nothing with a regular expression
    meta(enclosed).setIsDelimiterRegex(true);
    assertTrue(accepts(enclosed));
    SplitFieldToRowsMeta meta = meta(split(";", false, false, true));
    for (Consumer<IRowMeta> metadata :
        List.<Consumer<IRowMeta>>of(
            fields -> fields.getValueMeta(1).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
            fields -> {
              fields.getValueMeta(1).setLength(10);
              fields.getValueMeta(1).setOutputPaddingEnabled(true);
            })) {
      assertFalse(
          accepts(
              pipeline(
                  injector("src", metadata, "id", "Integer", "list", "String"),
                  transform("split", "SplitFieldToRows3", meta))));
    }
  }

  private static SplitFieldToRowsMeta meta(PipelineMeta pipelineMeta) {
    return (SplitFieldToRowsMeta) pipelineMeta.findTransform("split").getTransform();
  }

  private static boolean accepts(PipelineMeta pipelineMeta) throws Exception {
    return new SparkSplitFieldToRowsHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("split"), new Variables());
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Split field to rows",
        split(".", false, false, true),
        "split",
        new SparkSplitFieldToRowsHandler(),
        rows(INPUT, 1_000_000, 4, SparkSplitFieldToRowsHandlerTest::row),
        in ->
            in.select(
                    col("id"),
                    col("list"),
                    posexplode(functions.split(col("list"), "\\.", -1))
                        .as(new String[] {"item_nr", "item"}))
                .withColumn("item_nr", col("item_nr").plus(1)));
  }
}
