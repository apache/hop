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
package org.apache.hop.neo4j.transforms.gencsv;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.util.HashMap;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.neo4j.core.value.ValueMetaGraph;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GenerateCsvTest {

  private TransformMockHelper<GenerateCsvMeta, GenerateCsvData> helper;
  private GenerateCsvData data;
  private GenerateCsv generateCsv;

  @BeforeAll
  static void beforeAll() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>("Generate CSV", GenerateCsvMeta.class, GenerateCsvData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    data = new GenerateCsvData();
    generateCsv =
        new GenerateCsv(
            helper.transformMeta,
            new GenerateCsvMeta(),
            data,
            0,
            helper.pipelineMeta,
            helper.pipeline);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  /**
   * With a uniqueness strategy, an empty graph value failed with an NPE. It now adds nothing, as
   * the path without a uniqueness strategy already did.
   */
  @Test
  void emptyGraphValueAddsNothingToTheBuffer() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaGraph("graph"));
    data.graphFieldIndex = 0;
    data.indexedGraphData =
        new IndexedGraphData(UniquenessStrategy.First, UniquenessStrategy.First);

    assertDoesNotThrow(() -> generateCsv.addRowToBuffer(rowMeta, new Object[] {null}));
    assertTrue(data.indexedGraphData.getNodes().isEmpty());
    assertTrue(data.indexedGraphData.getRelationships().isEmpty());
  }

  /** A node property without a type failed with an NPE while building the error message. */
  @Test
  void nodePropertyWithoutTypeNamesTheProperty() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                generateCsv.writeNodeCsvHeader(
                    new ByteArrayOutputStream(), List.of(new IdType("age", null)), "id"));
    assertTrue(e.getMessage().contains("Property 'age' has no data type"), e.getMessage());
  }

  /** A relationship property without a type failed with an NPE while building the message. */
  @Test
  void relationshipPropertyWithoutTypeNamesTheProperty() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                generateCsv.writeRelsCsvHeader(
                    new ByteArrayOutputStream(),
                    List.of(new IdType("since", null)),
                    new HashMap<>()));
    assertTrue(e.getMessage().contains("Property 'since' has no data type"), e.getMessage());
  }
}
