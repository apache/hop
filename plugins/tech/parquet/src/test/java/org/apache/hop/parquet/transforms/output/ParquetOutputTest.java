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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/** Unit test for {@link ParquetOutput} */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class ParquetOutputTest {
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
  void initOmitsUnsetWriterOptions() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setCompressionCodec(null);
    meta.setVersion(null);
    meta.setWriteMode(null);
    ParquetOutput transform = createTransform(meta, new ParquetOutputData());

    assertTrue(transform.init());
    final var attributes = ExecutionAttributes.snapshot(transform);
    assertFalse(attributes.containsKey("hop.parquet.output.compression"));
    assertFalse(attributes.containsKey("hop.parquet.output.version"));
    assertFalse(attributes.containsKey("hop.parquet.output.write_mode"));
    assertEquals(0L, attributes.get("hop.parquet.output.partition_field_count"));
  }

  @Test
  void testInitCalculatesSizes() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setDataPageSize("1024");
    meta.setDictionaryPageSize("512");
    meta.setRowGroupSize("128");
    meta.setFileSplitSize("100");

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    assertTrue(output.init());
    assertEquals(1024, data.pageSize);
    assertEquals(512, data.dictionaryPageSize);
    assertEquals(128, data.rowGroupSize);
    assertEquals(100, data.maxSplitSizeRows);
  }

  @Test
  void testInitUsesDefaultsForInvalidValues() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setDataPageSize("invalid");
    meta.setDictionaryPageSize("");
    meta.setRowGroupSize(null);
    meta.setFileSplitSize("not-a-number");

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    assertTrue(output.init());
    assertEquals(ParquetProperties.DEFAULT_PAGE_SIZE, data.pageSize);
    assertEquals(ParquetProperties.DEFAULT_DICTIONARY_PAGE_SIZE, data.dictionaryPageSize);
    assertEquals(ParquetWriter.DEFAULT_BLOCK_SIZE, data.rowGroupSize);
    assertEquals(-1, data.maxSplitSizeRows);
  }

  @Test
  void testProcessRowWithNoInputRows() throws Exception {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = spy(createTransform(meta, data));

    assertTrue(output.init());
    doReturn(null).when(output).getRow();

    assertFalse(output.processRow());
  }

  @Test
  void testProcessRowMissingSourceField() throws Exception {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.getFields().add(new ParquetField("missing", "missing"));

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = spy(createTransform(meta, data));
    output.setInputRowMeta(new RowMeta());

    assertTrue(output.init());
    doReturn(new Object[] {1L}).when(output).getRow();

    org.junit.jupiter.api.Assertions.assertThrows(HopException.class, output::processRow);
  }

  @Test
  void testResolveOutputFieldsUsesAllInputFieldsWhenNoneConfigured() throws Exception {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaInteger("id"));
    inputRowMeta.addValueMeta(new ValueMetaString("name"));
    output.setInputRowMeta(inputRowMeta);

    output.resolveOutputFields();

    assertEquals(2, data.outputFields.size());
    assertEquals("id", data.outputFields.get(0).getSourceFieldName());
    assertEquals("id", data.outputFields.get(0).getTargetFieldName());
    assertEquals("name", data.outputFields.get(1).getSourceFieldName());
    assertEquals("name", data.outputFields.get(1).getTargetFieldName());
    assertEquals(0, data.sourceFieldIndexes.get(0));
    assertEquals(1, data.sourceFieldIndexes.get(1));
  }

  @Test
  void testResolveOutputFieldsUsesConfiguredFields() throws Exception {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    ParquetField id = new ParquetField("id", "identifier");
    id.setParquetType("Date");
    id.setPrecision("8");
    id.setScale("0");
    meta.getFields().add(id);
    meta.getFields().add(new ParquetField("name", ""));

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaInteger("id"));
    inputRowMeta.addValueMeta(new ValueMetaString("name"));
    output.setInputRowMeta(inputRowMeta);

    output.resolveOutputFields();

    assertEquals(2, data.outputFields.size());
    assertEquals("identifier", data.outputFields.get(0).getTargetFieldName());
    assertEquals("Date", data.outputFields.get(0).getParquetType());
    assertEquals("8", data.outputFields.get(0).getPrecision());
    assertEquals("0", data.outputFields.get(0).getScale());
    assertEquals("name", data.outputFields.get(1).getTargetFieldName());
    assertNull(data.outputFields.get(1).getParquetType());
  }

  @Test
  void testBuildFilenameCompressionBeforeExtensionByDefault() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameBase("/tmp/output");
    meta.setFilenameExtension("parquet");
    meta.setFilenameIncludingCopyNr(false);
    meta.setFilenameIncludingSplitNr(false);
    meta.setCompressionCodec(CompressionCodecName.SNAPPY);

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    assertEquals("/tmp/output.snappy.parquet", output.buildFilename(fixedDate()));
  }

  @Test
  void testBuildFilenameCompressionAfterExtensionWhenDisabled() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameBase("/tmp/output");
    meta.setFilenameExtension("parquet");
    meta.setFilenameIncludingCopyNr(false);
    meta.setFilenameIncludingSplitNr(false);
    meta.setFilenameCompressionBeforeExtension(false);
    meta.setCompressionCodec(CompressionCodecName.SNAPPY);

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    assertEquals("/tmp/output.parquet.snappy", output.buildFilename(fixedDate()));
  }

  @Test
  void testBuildFilenameUncompressedHasNoCodecExtension() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameBase("/tmp/output");
    meta.setFilenameExtension("parquet");
    meta.setFilenameIncludingCopyNr(false);
    meta.setFilenameIncludingSplitNr(false);
    meta.setCompressionCodec(CompressionCodecName.UNCOMPRESSED);

    ParquetOutputData data = new ParquetOutputData();
    ParquetOutput output = createTransform(meta, data);

    assertEquals("/tmp/output.parquet", output.buildFilename(fixedDate()));
  }

  @Test
  void testBuildFilenameWithEveryNamePart() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameBase("/tmp/output");
    meta.setFilenameExtension("parquet");
    meta.setFilenameIncludingDate(true);
    meta.setFilenameIncludingTime(true);
    meta.setFilenameIncludingDateTime(true);
    meta.setFilenameDateTimeFormat("yyyy-MM-dd'T'HH");
    meta.setFilenameIncludingCopyNr(true);
    meta.setFilenameIncludingSplitNr(true);
    meta.setCompressionCodec(CompressionCodecName.GZIP);

    ParquetOutputData data = new ParquetOutputData();
    data.split = 3;
    ParquetOutput output = createTransform(meta, data);

    assertEquals(
        "/tmp/output-20240115-103000-2024-01-15T10-00-0003.gz.parquet",
        output.buildFilename(fixedDate()));
  }

  @Test
  void testBuildFilenameDefaultsTheExtensionAndResolvesVariables() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setFilenameBase("${OUT}/data");
    meta.setFilenameExtension("");
    meta.setFilenameIncludingCopyNr(false);
    meta.setFilenameIncludingSplitNr(false);
    meta.setCompressionCodec(CompressionCodecName.UNCOMPRESSED);

    ParquetOutput output = createTransform(meta, new ParquetOutputData());
    output.setVariable("OUT", "/var/out");

    assertEquals("/var/out/data.parquet", output.buildFilename(fixedDate()));
  }

  @Test
  void testInitClampsMaxOpenPartitionsToAtLeastOne() {
    ParquetOutputMeta meta = new ParquetOutputMeta();
    meta.setMaxOpenPartitions("0");
    ParquetOutputData data = new ParquetOutputData();
    assertTrue(createTransform(meta, data).init());
    assertEquals(1, data.maxOpenPartitions);
  }

  @Test
  void testAvroTypeRejectsUnsupportedHopTypes() {
    IValueMeta unsupported = mock(IValueMeta.class);
    when(unsupported.getType()).thenReturn(IValueMeta.TYPE_INET);
    when(unsupported.getTypeDesc()).thenReturn("Internet Address");

    HopException e = assertThrows(HopException.class, () -> ParquetOutput.avroType(unsupported));
    assertTrue(e.getMessage().contains("Internet Address"));
  }

  private static Date fixedDate() {
    return new GregorianCalendar(2024, Calendar.JANUARY, 15, 10, 30, 0).getTime();
  }

  private ParquetOutput createTransform(ParquetOutputMeta meta, ParquetOutputData data) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Parquet Output", meta);
    pipelineMeta.addTransform(transformMeta);
    Pipeline pipeline = new LocalPipelineEngine(pipelineMeta);
    return new ParquetOutput(transformMeta, meta, data, 0, pipelineMeta, pipeline);
  }
}
