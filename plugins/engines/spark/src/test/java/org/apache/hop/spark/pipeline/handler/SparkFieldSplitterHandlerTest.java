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
import static org.apache.spark.sql.functions.split;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.fieldsplitter.FieldSplitterMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Field splitter as Spark's split gives Hop's parts, with Hop's null-if, if-null and trims. */
class SparkFieldSplitterHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("text", DataTypes.StringType, true)
          .add("after", DataTypes.StringType, true);

  private static final String[] TEXTS = {
    null,
    "",
    "a;b;c",
    "a;;c;",
    ";x",
    " ;  ;NULL;nu",
    "A;b;c;d;e",
    ";;",
    "  ",
    "null ;Nu;dflt",
    "x|y;z"
  };

  private static Object[] row(long i) {
    return new Object[] {i, TEXTS[(int) (i % TEXTS.length)], "after " + i};
  }

  private static FieldSplitterMeta.FSField field(
      String name, String nullIf, String ifNull, IValueMeta.TrimType trimType) {
    FieldSplitterMeta.FSField field = new FieldSplitterMeta.FSField();
    field.setName(name);
    field.setType("String");
    field.setLength(-1);
    field.setPrecision(-1);
    field.setNullIf(nullIf);
    field.setIfNull(ifNull);
    field.setTrimType(trimType);
    return field;
  }

  private static PipelineMeta splitter(
      String delimiter, boolean keep, String enclosure, FieldSplitterMeta.FSField... fields) {
    FieldSplitterMeta meta = new FieldSplitterMeta();
    meta.setSplitField("text");
    meta.setDelimiter(delimiter);
    meta.setEnclosure(enclosure);
    meta.setKeepSplitField(keep);
    for (FieldSplitterMeta.FSField field : fields) {
      meta.getFields().add(field);
    }
    return pipeline(
        injector("src", "id", "Integer", "text", "String", "after", "String"),
        transform("split", "FieldSplitter", meta));
  }

  private static FieldSplitterMeta.FSField[] plainFields() {
    FieldSplitterMeta.FSField[] fields = new FieldSplitterMeta.FSField[5];
    for (int i = 0; i < fields.length; i++) {
      fields[i] = field("f" + (i + 1), null, null, IValueMeta.TrimType.NONE);
    }
    return fields;
  }

  @Test
  void partsAsHop() throws Exception {
    for (String delimiter : new String[] {";", "|", ";;"}) {
      for (boolean keep : new boolean[] {false, true}) {
        assertSameRows(
            splitter(delimiter, keep, null, plainFields()),
            "split",
            new SparkFieldSplitterHandler(),
            rows(INPUT, 44, 2, SparkFieldSplitterHandlerTest::row));
      }
    }
  }

  @Test
  void otherSettingsRunAsHop() throws Exception {
    NativeTransformHarness.spark();
    for (PipelineMeta pipelineMeta :
        new PipelineMeta[] {
          splitter(";", false, "\"", plainFields()),
          splitter(";", false, null, field("f1", "NULL", null, IValueMeta.TrimType.NONE)),
          splitter(";", false, null, field("f1", null, "dflt", IValueMeta.TrimType.NONE)),
          splitter(";", false, null, field("f1", null, null, IValueMeta.TrimType.BOTH))
        }) {
      assertFalse(
          new SparkFieldSplitterHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("split"), new Variables()));
    }
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Field splitter",
        splitter(";", false, null, plainFields()),
        "split",
        new SparkFieldSplitterHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, i + ";b" + i + "; c ;;" + (i % 9), "x"}),
        in ->
            in.withColumn("parts", split(col("text"), ";", -1))
                .select(
                    col("id"),
                    col("parts").getItem(0).as("f1"),
                    col("parts").getItem(1).as("f2"),
                    col("parts").getItem(2).as("f3"),
                    col("parts").getItem(3).as("f4"),
                    col("parts").getItem(4).as("f5"),
                    col("after")));
  }

  @Test
  void paddedTextLeftToHop() throws Exception {
    // After a Text file output Hop splits the text padded to the field's length, or cut
    FieldSplitterMeta meta = new FieldSplitterMeta();
    meta.setSplitField("text");
    meta.setDelimiter(";");
    meta.getFields().add(field("f1", null, null, IValueMeta.TrimType.NONE));
    meta.getFields().add(field("f2", null, null, IValueMeta.TrimType.NONE));
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src",
                row -> {
                  IValueMeta text = row.searchValueMeta("text");
                  text.setLength(5);
                  text.setOutputPaddingEnabled(true);
                },
                "id",
                "Integer",
                "text",
                "String"),
            transform("split", "FieldSplitter", meta));
    assertFalse(
        new SparkFieldSplitterHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("split"), new Variables()));
  }
}
