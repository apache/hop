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
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sequence;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.clonerow.CloneRowMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Clone row as Spark's explode gives Hop's rows, clones after their row. */
class SparkCloneRowHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("copies", DataTypes.LongType, true);

  private static Object[] row(long i) {
    return new Object[] {i, i % 5 - 1};
  }

  private static PipelineMeta clone(boolean fromField) {
    CloneRowMeta meta = new CloneRowMeta();
    meta.setNrClones("3");
    meta.setNrCloneInField(fromField);
    meta.setNrCloneField("copies");
    meta.setAddCloneFlag(true);
    meta.setCloneFlagField("is_clone");
    meta.setAddCloneNum(true);
    meta.setCloneNumField("clone_nr");
    return pipeline(
        injector("src", "id", "Integer", "copies", "Integer"),
        transform("clone", "CloneRow", meta));
  }

  @Test
  void aFixedNumberAndANumberInAFieldAsHop() throws Exception {
    assertSameRows(
        clone(false),
        "clone",
        new SparkCloneRowHandler(),
        rows(INPUT, 20, 4, SparkCloneRowHandlerTest::row));
    assertSameRows(
        clone(true),
        "clone",
        new SparkCloneRowHandler(),
        rows(INPUT, 20, 4, SparkCloneRowHandlerTest::row));
  }

  @Test
  void withoutCloneFieldsAndOtherNumbersAsHop() throws Exception {
    for (String number : new String[] {"0", "-2", "", "none", "1k"}) {
      PipelineMeta pipelineMeta = clone(false);
      CloneRowMeta meta = (CloneRowMeta) pipelineMeta.findTransform("clone").getTransform();
      meta.setNrClones(number);
      meta.setAddCloneFlag(false);
      meta.setAddCloneNum("1k".equals(number));
      assertSameRows(
          pipelineMeta,
          "clone",
          new SparkCloneRowHandler(),
          rows(INPUT, 6, 2, SparkCloneRowHandlerTest::row));
    }
  }

  @Test
  void whatStaysHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = clone(false);
    CloneRowMeta meta = (CloneRowMeta) pipelineMeta.findTransform("clone").getTransform();
    assertTrue(accepts(pipelineMeta));
    meta.setNrClones("2m");
    assertFalse(accepts(pipelineMeta));
    meta.setNrClones("${Internal.Transform.CopyNr}");
    assertFalse(accepts(pipelineMeta));
    meta.setNrClones("1");
    meta.setCloneFlagField("");
    assertFalse(accepts(pipelineMeta));
    PipelineMeta text =
        pipeline(
            injector("src", "id", "Integer", "copies", "String"),
            transform("clone", "CloneRow", clone(true).findTransform("clone").getTransform()));
    assertFalse(accepts(text));
  }

  /** The row itself comes first, and then the run stops, as in Hop's transform. */
  @Test
  void aNullNumberOfClonesStops() throws Exception {
    Dataset<Row> output =
        NativeTransformHarness.run(
            clone(true),
            "clone",
            new SparkCloneRowHandler(),
            rows(INPUT, new Object[] {1L, null}),
            new Variables());
    assertThrows(Exception.class, output::collectAsList);
  }

  private static boolean accepts(PipelineMeta pipelineMeta) throws Exception {
    return new SparkCloneRowHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("clone"), new Variables());
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Clone row",
        clone(false),
        "clone",
        new SparkCloneRowHandler(),
        rows(INPUT, 1_000_000, 4, SparkCloneRowHandlerTest::row),
        in ->
            in.withColumn("clone_nr", explode(sequence(lit(0L), lit(3L))))
                .withColumn("is_clone", col("clone_nr").gt(0)));
  }
}
