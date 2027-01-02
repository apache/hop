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

package org.apache.hop.spark.pipeline;

import static org.apache.spark.sql.functions.spark_partition_id;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.csvinput.CsvInputField;
import org.apache.hop.pipeline.transforms.csvinput.CsvInputMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.handler.NativeTransformHarness;
import org.apache.spark.SparkException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SparkSplitSourceTest {
  @TempDir Path tempDir;

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true"})
  void readsClassicCsvWithOrWithoutSplits(boolean nativeTransforms, boolean parallelCsv)
      throws Exception {
    var spark = NativeTransformHarness.spark();
    Path file = tempDir.resolve("rows.csv");
    List<String> lines = new ArrayList<>();
    lines.add("id;label");
    for (long i = 0; i < 80; i++) {
      lines.add(i + ";\"café;" + i + "\"");
    }
    Files.write(file, lines);

    HopPipelineMetaToSparkConverter converter =
        converter(file, nativeTransforms, parallelCsv, true, "4");
    try {
      Dataset<Row> result = converter.createDataset(spark);
      List<Row> rows = result.withColumn("partition", spark_partition_id()).collectAsList();
      assertEquals(
          LongStream.range(0, 80).boxed().toList(), rows.stream().map(r -> r.getLong(0)).toList());
      for (Row row : rows) {
        assertEquals("café;" + row.getLong(0), row.getString(1));
      }
      if (nativeTransforms && parallelCsv) {
        assertEquals(4, rows.stream().map(row -> row.getInt(2)).distinct().count());
        assertFalse(result.queryExecution().executedPlan().toString().contains("Exchange"));
      } else {
        assertTrue(result.queryExecution().executedPlan().toString().contains("Exchange"));
      }
    } finally {
      converter.unpersistAll();
    }
  }

  @Test
  void takingOneRowDoesNotReadTheRestOfItsSplit() throws Exception {
    var spark = NativeTransformHarness.spark();
    Path file = tempDir.resolve("bad-tail.csv");
    Files.writeString(file, "id;label\n1;ok\nnot-a-number;bad\n");
    HopPipelineMetaToSparkConverter converter = converter(file, true, true, false, "1");
    try {
      Dataset<Row> result = converter.createDataset(spark);
      assertEquals(1L, result.takeAsList(1).get(0).getLong(0));
      assertThrows(SparkException.class, result::collectAsList);
    } finally {
      converter.unpersistAll();
    }
  }

  private static HopPipelineMetaToSparkConverter converter(
      Path file,
      boolean nativeTransforms,
      boolean parallelCsv,
      boolean lazyConversion,
      String partitions)
      throws Exception {
    CsvInputMeta csv = new CsvInputMeta();
    csv.setFilename("${CSV_FILE}");
    csv.setEncoding("UTF-8");
    csv.setDelimiter(";");
    csv.setRunningInParallel(parallelCsv);
    csv.setLazyConversionActive(lazyConversion);
    CsvInputField id = new CsvInputField("id", 0, -1);
    id.setType(IValueMeta.TYPE_INTEGER);
    csv.setInputFields(List.of(id, new CsvInputField("label", 1, -1)));
    PipelineMeta pipeline = new PipelineMeta();
    pipeline.addTransform(new TransformMeta("CSVInput", "csv", csv));
    Variables variables = new Variables();
    variables.setVariable("CSV_FILE", file.toAbsolutePath().toString());
    variables.setVariable("SOURCE_PARTITIONS", partitions);
    SparkPipelineRunConfiguration config = new SparkPipelineRunConfiguration();
    config.setNativeTransforms(nativeTransforms);
    config.setSourcePartitions("${SOURCE_PARTITIONS}");
    return new HopPipelineMetaToSparkConverter(
        variables, pipeline, new MemoryMetadataProvider(), "spark", config);
  }
}
