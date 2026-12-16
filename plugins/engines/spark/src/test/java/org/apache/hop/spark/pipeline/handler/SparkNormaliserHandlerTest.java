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
import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.sql.Timestamp;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.normaliser.NormaliserField;
import org.apache.hop.pipeline.transforms.normaliser.NormaliserKeyField;
import org.apache.hop.pipeline.transforms.normaliser.NormaliserMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Row normaliser as Spark's explode gives Hop's rows, in Hop's order. */
class SparkNormaliserHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("q1", DataTypes.LongType, true)
          .add("q2", DataTypes.LongType, true)
          .add("p1", DataTypes.DoubleType, true)
          .add("label", DataTypes.StringType, true)
          .add("t", DataTypes.TimestampType, true);

  private static final Double[] PS = {1.5, null, -0.0, 1234567.891, Double.NaN};

  private static Object[] row(long i) {
    return new Object[] {
      i,
      i % 4 == 1 ? null : i * 3,
      -i,
      PS[(int) (i % PS.length)],
      i % 3 == 0 ? null : "row " + i,
      new Timestamp(1_700_000_000_000L + i)
    };
  }

  private static NormaliserField field(String name, String type, String norm) {
    NormaliserField field = new NormaliserField();
    field.setName(name);
    field.setValue(type);
    field.setNorm(norm);
    return field;
  }

  private static PipelineMeta normaliser(String[] injected, NormaliserField... fields) {
    NormaliserMeta meta = new NormaliserMeta();
    meta.setDefault();
    for (NormaliserField field : fields) {
      meta.getNormaliserFields().add(field);
    }
    return pipeline(injector("src", injected), transform("norm", "Normaliser", meta));
  }

  private static final String[] ALL = {
    "id", "Integer", "q1", "Integer", "q2", "Integer", "p1", "Number", "label", "String", "t",
    "Date"
  };

  @Test
  void typesAndMixedFieldsAsHop() throws Exception {
    assertSameRows(
        normaliser(
            ALL,
            field("q1", "Q1", "quantity"),
            // listed out of order: q2's price is in the same row as q1's
            field("p1", "Q1", "price"),
            field("q2", "Q2", "quantity"),
            // a mixed field: the text of a number and a String
            field("label", "Q2", "price"),
            // a third type without a quantity
            field("label", "L", "note")),
        "norm",
        new SparkNormaliserHandler(),
        rows(INPUT, 60, 3, SparkNormaliserHandlerTest::row));
  }

  @Test
  void everyFieldAsHop() throws Exception {
    // No fields listed: every input field, here an Integer and a String, into the value field
    assertSameRows(
        normaliser(new String[] {"q1", "Integer", "label", "String"}),
        "norm",
        new SparkNormaliserHandler(),
        rows(
            new StructType()
                .add("q1", DataTypes.LongType, true)
                .add("label", DataTypes.StringType, true),
            40,
            2,
            i -> new Object[] {i % 5 == 0 ? null : i, "v" + i}));
  }

  @Test
  void datesAsTextAsHop() throws Exception {
    // A date and a number in one field: its text, with Hop's own conversion for the date
    assertSameRows(
        normaliser(ALL, field("q1", "A", "v"), field("t", "B", "v"), field("p1", "C", "v")),
        "norm",
        new SparkNormaliserHandler(),
        rows(INPUT, 40, 3, SparkNormaliserHandlerTest::row));
  }

  @Test
  void missingAndTwiceMappedFieldsRunAsHop() throws Exception {
    NativeTransformHarness.spark();
    for (PipelineMeta pipelineMeta :
        new PipelineMeta[] {
          normaliser(ALL, field("nothere", "A", "v")),
          normaliser(ALL, field("q1", "A", "v"), field("q2", "A", "v"))
        }) {
      assertFalse(
          new SparkNormaliserHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("norm"), new Variables()));
    }
  }

  @Test
  void keyFieldsAndTrimmedFields() throws Exception {
    PipelineMeta keys = normaliser(new String[] {"id", "Integer", "q1", "Integer"});
    NormaliserMeta meta = (NormaliserMeta) keys.findTransform("norm").getTransform();
    NormaliserKeyField key = new NormaliserKeyField();
    key.setName("ID");
    meta.getKeyFields().add(key);
    StructType input =
        new StructType().add("id", DataTypes.LongType, true).add("q1", DataTypes.LongType, true);
    assertSameRows(
        keys, "norm", new SparkNormaliserHandler(), rows(input, 20, 2, i -> new Object[] {i, -i}));
    key.setName("gone");
    assertFalse(accepts(keys));

    // The text of a number in a mixed field would be trimmed
    PipelineMeta mixed =
        pipeline(
            injector(
                "src",
                fields -> fields.getValueMeta(1).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                ALL),
            transform(
                "norm",
                "Normaliser",
                normaliser(ALL, field("q1", "A", "v"), field("label", "B", "v"))
                    .findTransform("norm")
                    .getTransform()));
    assertFalse(accepts(mixed));
  }

  private static boolean accepts(PipelineMeta pipelineMeta) throws Exception {
    return new SparkNormaliserHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("norm"), new Variables());
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Row normaliser",
        normaliser(
            ALL,
            field("q1", "Q1", "quantity"),
            field("p1", "Q1", "price"),
            field("q2", "Q2", "quantity")),
        "norm",
        new SparkNormaliserHandler(),
        rows(INPUT, 2_000_000, 4, SparkNormaliserHandlerTest::row),
        in ->
            in.select(
                    col("id"),
                    col("label"),
                    col("t"),
                    explode(
                            array(
                                struct(
                                    lit("Q1").as("t"),
                                    col("q1").as("quantity"),
                                    col("p1").as("price")),
                                struct(
                                    lit("Q2").as("t"),
                                    col("q2").as("quantity"),
                                    lit(null).cast("double").as("price"))))
                        .as("n"))
                .select(
                    col("id"),
                    col("label"),
                    col("t"),
                    col("n.t").as("typefield"),
                    col("n.quantity"),
                    col("n.price")));
  }
}
