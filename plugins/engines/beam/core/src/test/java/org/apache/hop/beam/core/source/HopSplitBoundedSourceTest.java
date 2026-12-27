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
 *
 */

package org.apache.hop.beam.core.source;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.NoSuchElementException;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.shared.VariableValue;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.source.SplitSourceReader;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HopSplitBoundedSourceTest {
  private static final String XML =
      "<transform><name>read</name><type>TestSource</type></transform>";
  private static final SourceSplit FIRST = new SourceSplit("test", 0, 10);
  private static final SourceSplit SECOND = new SourceSplit("test", 10, 30);

  @BeforeAll
  static void init() throws Exception {
    BeamHop.init();
  }

  @Test
  void splitsOnceAndUsesHopCoder() throws Exception {
    final var source = source(List.of(FIRST, SECOND));
    final var leaves = source.split(1, null);
    assertEquals(2, leaves.size());
    assertEquals(30, source.getEstimatedSizeBytes(null));
    assertEquals(10, leaves.get(0).getEstimatedSizeBytes(null));
    assertEquals(20, leaves.get(1).getEstimatedSizeBytes(null));
    assertEquals(List.of(leaves.get(0)), leaves.get(0).split(1, null));
    assertInstanceOf(HopRowCoder.class, source.getOutputCoder());
  }

  @Test
  void unsplitReadSkipsEmptySplitsAndReturnsNormalStorageInDeclaredOrder() throws Exception {
    final var empty = mock(SplitSourceReader.class);
    final var rows = mock(SplitSourceReader.class);
    final var written = new RowMeta();
    final var lazy = new ValueMetaString("name");
    lazy.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
    lazy.setStorageMetadata(new ValueMetaString("name"));
    written.addValueMeta(lazy);
    written.addValueMeta(new ValueMetaString("extra"));
    written.addValueMeta(new ValueMetaInteger("id"));
    when(rows.advance()).thenReturn(true, false);
    when(rows.rowMeta()).thenReturn(written);
    when(rows.current())
        .thenReturn(new Object[] {"Hop".getBytes(StandardCharsets.UTF_8), "x", 42L});

    final var source = source(List.of(FIRST, SECOND));
    try (final var open = mockStatic(SplitSourceReader.class);
        final var reader = source.createReader(null)) {
      open.when(
              () ->
                  SplitSourceReader.open(
                      eq("read"), eq("TestSource"), eq(XML), eq(FIRST), any(), any()))
          .thenReturn(empty);
      open.when(
              () ->
                  SplitSourceReader.open(
                      eq("read"), eq("TestSource"), eq(XML), eq(SECOND), any(), any()))
          .thenAnswer(
              call -> {
                final IVariables variables = call.getArgument(4);
                assertEquals("value", variables.getVariable("TEST_VARIABLE"));
                assertInstanceOf(SerializableMetadataProvider.class, call.getArgument(5));
                return rows;
              });

      assertSame(source, reader.getCurrentSource());
      assertThrows(NoSuchElementException.class, reader::getCurrent);
      assertTrue(reader.start());
      assertArrayEquals(new Object[] {42L, "Hop"}, reader.getCurrent().getRow());
      assertFalse(reader.advance());
      assertThrows(NoSuchElementException.class, reader::getCurrent);
    }
    verify(empty).close();
    verify(rows).close();
  }

  @Test
  void closesFailedReaderAndPreservesCause() throws Exception {
    final var splitReader = mock(SplitSourceReader.class);
    final var failure = new HopException("read failed");
    when(splitReader.advance()).thenThrow(failure);

    try (final var open = mockStatic(SplitSourceReader.class);
        final var reader = source(List.of(FIRST)).createReader(null)) {
      open.when(
              () ->
                  SplitSourceReader.open(
                      eq("read"), eq("TestSource"), eq(XML), eq(FIRST), any(), any()))
          .thenReturn(splitReader);
      assertSame(failure, assertThrows(IOException.class, reader::start).getCause());
    }
    verify(splitReader).close();
  }

  private static HopSplitBoundedSource source(List<SourceSplit> splits) throws HopException {
    final var declared = new RowMeta();
    declared.addValueMeta(new ValueMetaInteger("id"));
    declared.addValueMeta(new ValueMetaString("name"));
    return new HopSplitBoundedSource(
        "read",
        "TestSource",
        XML,
        splits,
        List.of(new VariableValue("TEST_VARIABLE", "value")),
        new SerializableMetadataProvider().toJson(),
        JsonRowMeta.toJson(declared));
  }
}
