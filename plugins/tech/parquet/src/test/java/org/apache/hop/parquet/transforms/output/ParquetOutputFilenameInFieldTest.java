/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.parquet.transforms.output;

import static org.junit.Assert.assertThrows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** Tests for the "accept file name from field" option of {@link ParquetOutput}. */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class ParquetOutputFilenameInFieldTest {

  @TempDir private Path tempDir;

  private TransformMockHelper<ParquetOutputMeta, ParquetOutputData> mockHelper;

  @BeforeEach
  void setUp() {
    mockHelper =
        new TransformMockHelper<>(
            "Parquet Output", ParquetOutputMeta.class, ParquetOutputData.class);
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
    when(mockHelper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  @Test
  void writesOneFilePerNameAndRoutesEveryRowToItsFile() throws Exception {
    runRows(fieldMeta(), row("a", 1), row("a", 2), row("b", 3), row("c", 4), row("c", 5));

    assertEquals(List.of("a.parquet", "b.parquet", "c.parquet"), names(tempDir));
    assertEquals(List.of(1L, 2L), ids("a.parquet"));
    assertEquals(List.of(3L), ids("b.parquet"));
    assertEquals(List.of(4L, 5L), ids("c.parquet"));
  }

  @Test
  void aRandomNameOnEveryRowWritesOneFilePerRow() throws Exception {
    Object[][] rows = new Object[25][];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = row(UUID.randomUUID().toString(), i);
    }

    runRows(fieldMeta(), rows);

    List<String> files = names(tempDir);
    assertEquals(25, files.size());
    for (String file : files) {
      assertEquals(1, ids(file).size(), file);
    }
  }

  @Test
  void anEmptyNameIsRejected() {
    HopException e =
        assertThrows(HopException.class, () -> runRows(fieldMeta(), new Object[] {"", 1L}));

    assertTrue(e.getMessage().contains("empty or null"), e.getMessage());
  }

  private ParquetOutputMeta fieldMeta() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameInField(true);
    meta.setFilenameField("filename");
    meta.setFilenameExtension("parquet");
    meta.setCompressionCodec(CompressionCodecName.UNCOMPRESSED);
    // Every open writer buffers up to one row group, and the default is 256MB.
    meta.setRowGroupSize("4096");
    meta.setDataPageSize("1024");
    meta.setDictionaryPageSize("512");
    return meta;
  }

  private Object[] row(String name, long id) {
    return new Object[] {tempDir.resolve(name).toString(), id};
  }

  private void runRows(ParquetOutputMeta meta, Object[]... rows) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Parquet Output", meta);
    pipelineMeta.addTransform(transformMeta);
    Pipeline pipeline = new LocalPipelineEngine(pipelineMeta);
    ParquetOutput output =
        spy(
            new ParquetOutput(
                transformMeta, meta, new ParquetOutputData(), 0, pipelineMeta, pipeline));

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("filename"));
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    output.setInputRowMeta(rowMeta);
    assertTrue(output.init());

    List<Object[]> remaining = new ArrayList<>(List.of(rows));
    doNothing().when(output).putRow(any(), any());
    doAnswer(invocation -> remaining.isEmpty() ? null : remaining.remove(0)).when(output).getRow();

    while (output.processRow()) {}
  }

  private List<Long> ids(String filename) throws Exception {
    List<org.apache.hop.parquet.transforms.input.ParquetField> fields =
        List.of(
            new org.apache.hop.parquet.transforms.input.ParquetField(
                "id", "id", "Integer", null, "0", "0"));
    List<Long> ids = new ArrayList<>();
    for (RowMetaAndData row :
        ParquetTestUtil.readAllRows(tempDir.resolve(filename).toString(), fields)) {
      ids.add(row.getInteger("id", -1L));
    }
    return ids;
  }

  private static List<String> names(Path folder) throws IOException {
    try (Stream<Path> stream = Files.list(folder)) {
      return stream
          .filter(Files::isRegularFile)
          .sorted(Comparator.naturalOrder())
          .map(p -> p.getFileName().toString())
          .toList();
    }
  }
}
