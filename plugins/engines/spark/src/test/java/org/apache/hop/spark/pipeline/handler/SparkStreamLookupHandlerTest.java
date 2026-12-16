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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.lit;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.Lookup;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.MatchKey;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.ReturnValue;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Stream lookup as a broadcast left join gives Hop's rows, in the main stream's order. */
class SparkStreamLookupHandlerTest {

  private static final StructType MAIN =
      new StructType().add("code", DataTypes.StringType, true).add("n", DataTypes.LongType, true);
  private static final StructType LOOKUP =
      new StructType()
          .add("code", DataTypes.StringType, true)
          .add("label", DataTypes.StringType, true)
          .add("rate", DataTypes.LongType, true);

  private static Object[] mainRow(long i) {
    String[] codes = {"A", "B", "C", "", null, "Z"};
    return new Object[] {codes[(int) (i % codes.length)], i};
  }

  /** A twice (the second wins), a null key, no Z. */
  private static Object[] lookupRow(long i) {
    Object[][] rows = {
      {"A", "first a", 1L},
      {"B", "bee", 2L},
      {"A", "second a", 3L},
      {null, "nothing", 4L},
      {"C", null, 5L}
    };
    return rows[(int) i];
  }

  private static ReturnValue value(String name, String rename, String fallback, int type) {
    ReturnValue value = new ReturnValue();
    value.setValue(name);
    value.setValueName(rename);
    value.setValueDefault(fallback);
    value.setValueDefaultType(type);
    return value;
  }

  private static PipelineMeta lookup() {
    return lookup(true, false);
  }

  private static PipelineMeta lookup(boolean preserveMemory, boolean sortedList) {
    StreamLookupMeta meta = new StreamLookupMeta();
    meta.setMemoryPreservationActive(preserveMemory);
    meta.setUsingSortedList(sortedList);
    meta.setSourceTransformName("lookup");
    Lookup lookup = new Lookup();
    MatchKey key = new MatchKey();
    key.setKeyStream("code");
    key.setKeyLookup("code");
    lookup.getMatchKeys().add(key);
    lookup.getReturnValues().add(value("label", "label", "none", IValueMeta.TYPE_STRING));
    lookup.getReturnValues().add(value("rate", "rate", "-1", IValueMeta.TYPE_INTEGER));
    meta.setLookup(lookup);
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta main = injector("main", "code", "String", "n", "Integer");
    TransformMeta info = injector("lookup", "code", "String", "label", "String", "rate", "Integer");
    TransformMeta stream = transform("lookup value", "StreamLookup", meta);
    pipelineMeta.addTransform(main);
    pipelineMeta.addTransform(info);
    pipelineMeta.addTransform(stream);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(main, stream));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(info, stream));
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    return pipelineMeta;
  }

  private static Dataset<Row> run(
      PipelineMeta pipelineMeta,
      ISparkPipelineTransformHandler handler,
      Dataset<Row> main,
      Dataset<Row> lookup)
      throws Exception {
    TransformMeta stream = pipelineMeta.findTransform("lookup value");
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(
            new Variables(), pipelineMeta.findTransform("main"), stream, null);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    datasets.put("lookup", lookup);
    handler.handleTransform(
        LogChannel.GENERAL,
        new Variables(),
        "spark",
        new SparkPipelineRunConfiguration(),
        new MemoryMetadataProvider(),
        "{}",
        pipelineMeta,
        stream,
        datasets,
        NativeTransformHarness.spark(),
        rowMeta,
        List.of(pipelineMeta.findTransform("main")),
        main);
    return datasets.get("lookup value");
  }

  @Test
  void lastRowWinsNullKeysAndDefaultsAsHop() throws Exception {
    NativeTransformHarness.spark();
    for (boolean[] mode : new boolean[][] {{true, false}, {true, true}, {false, false}}) {
      assertSameRows(lookup(mode[0], mode[1]));
    }
  }

  private static void assertSameRows(PipelineMeta pipelineMeta) throws Exception {
    assertSameRows(
        pipelineMeta,
        rows(MAIN, 60, 4, SparkStreamLookupHandlerTest::mainRow),
        rows(LOOKUP, 5, 2, SparkStreamLookupHandlerTest::lookupRow));
  }

  private static void assertSameRows(
      PipelineMeta pipelineMeta, Dataset<Row> main, Dataset<Row> lookup) throws Exception {
    assertTrue(
        new SparkStreamLookupHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("lookup value"), new Variables()));
    List<String> hop =
        NativeTransformHarness.text(
            run(pipelineMeta, new SparkGenericTransformHandler(), main, lookup).collectAsList());
    Dataset<Row> nativeRows = run(pipelineMeta, new SparkStreamLookupHandler(), main, lookup);
    assertEquals(
        NativeTransformHarness.fields(
            run(pipelineMeta, new SparkGenericTransformHandler(), main, lookup).schema()),
        NativeTransformHarness.fields(nativeRows.schema()));
    assertEquals(hop, NativeTransformHarness.text(nativeRows.collectAsList()));
  }

  /** The default of a row without a match, for each type of default on each type of field. */
  @Test
  void defaultsAsHop() throws Exception {
    NativeTransformHarness.spark();
    int compared = 0;
    for (int type :
        new int[] {
          IValueMeta.TYPE_NONE,
          IValueMeta.TYPE_STRING,
          IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE
        }) {
      for (String text : new String[] {null, "", "12", "y", "abc"}) {
        PipelineMeta pipelineMeta = lookup();
        List<ReturnValue> values =
            ((StreamLookupMeta) pipelineMeta.findTransform("lookup value").getTransform())
                .getLookup()
                .getReturnValues();
        values.clear();
        values.add(value("label", "label", text, type));
        if (accepts(pipelineMeta)) {
          assertSameRows(pipelineMeta);
          compared++;
        }
        values.clear();
        values.add(value("rate", "rate", text, type));
        if (accepts(pipelineMeta)) {
          assertSameRows(pipelineMeta);
          compared++;
        }
      }
    }
    assertTrue(compared > 30, compared + " compared");
  }

  /** Keys and values of the other types, a Boolean without a default, and two keys. */
  @Test
  void otherTypesAsHop() throws Exception {
    StructType schema =
        new StructType()
            .add("day", DataTypes.TimestampType, true)
            .add("flag", DataTypes.BooleanType, true)
            .add("big", DataTypes.createDecimalType(38, 18), true);
    String[] fields = {"day", "Date", "flag", "Boolean", "big", "BigNumber"};
    for (boolean[] mode : new boolean[][] {{true, false}, {true, true}, {false, false}}) {
      PipelineMeta pipelineMeta = lookup(mode[0], mode[1]);
      StreamLookupMeta meta =
          (StreamLookupMeta) pipelineMeta.findTransform("lookup value").getTransform();
      meta.getLookup().getMatchKeys().clear();
      for (String name : new String[] {"day", "flag"}) {
        MatchKey key = new MatchKey();
        key.setKeyStream(name);
        key.setKeyLookup(name);
        meta.getLookup().getMatchKeys().add(key);
      }
      meta.getLookup().getReturnValues().clear();
      meta.getLookup().getReturnValues().add(value("flag", "found", null, IValueMeta.TYPE_BOOLEAN));
      meta.getLookup()
          .getReturnValues()
          .add(value("big", "amount", "1.5", IValueMeta.TYPE_BIGNUMBER));
      meta.getLookup().getReturnValues().add(value("day", "since", "", IValueMeta.TYPE_DATE));
      pipelineMeta.findTransform("main").setTransform(injector("main", fields).getTransform());
      pipelineMeta.findTransform("lookup").setTransform(injector("lookup", fields).getTransform());
      assertSameRows(
          pipelineMeta,
          rows(schema, 24, 3, i -> otherRow(i, 0)),
          // Microseconds, as a native source gives them: Hop's dates go to the millisecond
          rows(schema, 6, 2, i -> otherRow(i, 250_000)));
    }
  }

  private static Object[] otherRow(long i, int nanos) {
    Timestamp day = new Timestamp(1_700_000_000_000L + i % 8 * 86_400_000L);
    day.setNanos(day.getNanos() + nanos);
    return new Object[] {
      i % 5 == 4 ? null : day, i % 3 == 2 ? null : (Object) (i % 2 == 0), BigDecimal.valueOf(i, 2)
    };
  }

  private static boolean accepts(PipelineMeta pipelineMeta) throws Exception {
    return new SparkStreamLookupHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("lookup value"), new Variables());
  }

  /** Spark gives up on a broadcast after a time, Hop's transform waits for its lookup rows. */
  @Test
  void aSlowLookupIsWaitedFor() throws Exception {
    NativeTransformHarness.spark().conf().set("spark.sql.broadcastTimeout", "1");
    try {
      Dataset<Row> slow =
          rows(
              LOOKUP,
              5,
              2,
              i -> {
                try {
                  Thread.sleep(700);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
                return lookupRow(i);
              });
      assertSameRows(lookup(), rows(MAIN, 6, 2, SparkStreamLookupHandlerTest::mainRow), slow);
    } finally {
      NativeTransformHarness.spark().conf().unset("spark.sql.broadcastTimeout");
    }
  }

  @Test
  void benchmark() throws Exception {
    if (!NativeTransformHarness.benchmarking()) {
      return;
    }
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = lookup();
    Dataset<Row> main =
        rows(MAIN, 2_000_000, 4, i -> new Object[] {"k" + (i % 100_000), i})
            .persist(org.apache.spark.storage.StorageLevel.MEMORY_ONLY());
    Dataset<Row> lookup =
        rows(LOOKUP, 100_000, 2, i -> new Object[] {"k" + i, "label " + i, i})
            .persist(org.apache.spark.storage.StorageLevel.MEMORY_ONLY());
    main.count();
    lookup.count();
    long[] median = new long[2];
    ISparkPipelineTransformHandler[] handlers = {
      new SparkGenericTransformHandler(), new SparkStreamLookupHandler()
    };
    for (int h = 0; h < 2; h++) {
      List<Long> times = new ArrayList<>();
      for (int r = 0; r < 4; r++) {
        long t0 = System.nanoTime();
        run(pipelineMeta, handlers[h], main, lookup)
            .write()
            .format("noop")
            .mode("overwrite")
            .save();
        if (r > 0) {
          times.add((System.nanoTime() - t0) / 1_000_000);
        }
      }
      java.util.Collections.sort(times);
      median[h] = times.get(1);
    }
    List<Long> plainRuns = new ArrayList<>();
    for (int r = 0; r < 4; r++) {
      long start = System.nanoTime();
      main.join(broadcast(lookup), main.col("code").equalTo(lookup.col("code")), "left")
          .select(
              main.col("code"),
              main.col("n"),
              coalesce(lookup.col("label"), lit("none")).as("label"),
              coalesce(lookup.col("rate"), lit(-1L)).as("rate"))
          .write()
          .format("noop")
          .mode("overwrite")
          .save();
      if (r > 0) {
        plainRuns.add((System.nanoTime() - start) / 1_000_000);
      }
    }
    plainRuns.sort(null);
    long plain = plainRuns.get(plainRuns.size() / 2);
    System.out.printf(
        "BENCH3 %-28s Hop %6d ms  native %6d ms  plain Spark %6d ms%n",
        "Stream lookup", median[0], median[1], plain);
  }
}
