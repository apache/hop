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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.rowgenerator.GeneratorField;
import org.apache.hop.pipeline.transforms.rowgenerator.RowGeneratorMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

/** Row generator as Spark's range makes Hop's rows. */
class SparkRowGeneratorHandlerTest {

  private static GeneratorField field(String name, String type, String value, String format) {
    GeneratorField field = new GeneratorField();
    field.setName(name);
    field.setType(type);
    field.setValue(value);
    field.setFormat(format);
    field.setLength(-1);
    field.setPrecision(-1);
    return field;
  }

  private static PipelineMeta generator(String limit) {
    RowGeneratorMeta meta = new RowGeneratorMeta();
    meta.setRowLimit(limit);
    meta.getFields().add(field("id", "Integer", "7", null));
    meta.getFields().add(field("amount", "Number", "1,234.50", "#,##0.00"));
    meta.getFields().add(field("name", "String", "generated", null));
    meta.getFields().add(field("day", "Date", "2026/11/15", "yyyy/MM/dd"));
    meta.getFields().add(field("flag", "Boolean", "Y", null));
    meta.getFields().add(field("empty", "String", null, null));
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(NativeTransformHarness.transform("generate", "RowGenerator", meta));
    return pipelineMeta;
  }

  private static Dataset<Row> run(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler, IVariables variables)
      throws Exception {
    TransformMeta generate = pipelineMeta.findTransform("generate");
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setSourcePartitions("4");
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    handler.handleTransform(
        LogChannel.GENERAL,
        variables,
        "spark",
        runConfiguration,
        new MemoryMetadataProvider(),
        "{}",
        pipelineMeta,
        generate,
        datasets,
        NativeTransformHarness.spark(),
        new RowMeta(),
        List.of(),
        null);
    return datasets.get("generate");
  }

  @Test
  void theRowsAreHops() throws Exception {
    NativeTransformHarness.spark();
    Variables variables = new Variables();
    variables.setVariable("ROWS", "25");
    PipelineMeta pipelineMeta = generator("${ROWS}");
    assertTrue(
        new SparkRowGeneratorHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("generate"), variables));
    Dataset<Row> hop = run(pipelineMeta, new SparkGenericTransformHandler(), variables);
    Dataset<Row> spark = run(pipelineMeta, new SparkRowGeneratorHandler(), variables);
    assertEquals(
        NativeTransformHarness.fields(hop.schema()), NativeTransformHarness.fields(spark.schema()));
    List<String> hopRows = new ArrayList<>(NativeTransformHarness.text(hop.collectAsList()));
    List<String> sparkRows = new ArrayList<>(NativeTransformHarness.text(spark.collectAsList()));
    Collections.sort(hopRows);
    Collections.sort(sparkRows);
    assertEquals(25, sparkRows.size());
    assertEquals(hopRows, sparkRows);
    assertEquals(4, spark.toJavaRDD().getNumPartitions());
  }

  @Test
  void aReadableLimitAndWhatStaysHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = generator("2k");
    assertTrue(accepts(pipelineMeta));
    assertEquals(
        run(pipelineMeta, new SparkGenericTransformHandler(), new Variables()).count(),
        run(pipelineMeta, new SparkRowGeneratorHandler(), new Variables()).count());
    assertEquals(0, run(generator("0"), new SparkRowGeneratorHandler(), new Variables()).count());
    assertFalse(accepts(generator("many")));
    assertFalse(accepts(generator("${Internal.Transform.CopyNr}")));
    PipelineMeta endless = generator("10");
    ((RowGeneratorMeta) endless.findTransform("generate").getTransform()).setNeverEnding(true);
    assertFalse(accepts(endless));
  }

  private static boolean accepts(PipelineMeta pipelineMeta) throws Exception {
    return new SparkRowGeneratorHandler()
        .accepts(pipelineMeta, pipelineMeta.findTransform("generate"), new Variables());
  }

  @Test
  void benchmark() throws Exception {
    if (!NativeTransformHarness.benchmarking()) {
      return;
    }
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = generator("5000000");
    long[] median = new long[2];
    ISparkPipelineTransformHandler[] handlers = {
      new SparkGenericTransformHandler(), new SparkRowGeneratorHandler()
    };
    for (int h = 0; h < 2; h++) {
      List<Long> times = new ArrayList<>();
      for (int r = 0; r < 4; r++) {
        long t0 = System.nanoTime();
        run(pipelineMeta, handlers[h], new Variables())
            .write()
            .format("noop")
            .mode("overwrite")
            .save();
        if (r > 0) {
          times.add((System.nanoTime() - t0) / 1_000_000);
        }
      }
      Collections.sort(times);
      median[h] = times.get(1);
    }
    System.out.printf(
        "BENCH %-28s 5,000,000 rows, 4 source partitions  Hop %6d ms  native %6d ms  (%.1fx)%n",
        "Row generator", median[0], median[1], (double) median[0] / median[1]);
  }
}
