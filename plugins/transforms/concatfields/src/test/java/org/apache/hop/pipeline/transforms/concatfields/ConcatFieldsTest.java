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
package org.apache.hop.pipeline.transforms.concatfields;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class ConcatFieldsTest {

  private TransformMockHelper<ConcatFieldsMeta, ConcatFieldsData> tmh;

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeEach
  void setUp() {
    tmh = new TransformMockHelper<>("ConcatFields", ConcatFieldsMeta.class, ConcatFieldsData.class);
    when(tmh.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(tmh.iLogChannel);
    when(tmh.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void cleanUp() {
    tmh.cleanUp();
  }

  @Test
  void testMissingTrimType() {

    // Create input rowset
    RowMeta inputRowMeta = new RowMeta();
    ValueMetaString field1 = new ValueMetaString("f1");
    inputRowMeta.addValueMeta(field1);
    ValueMetaString field2 = new ValueMetaString("f2");
    inputRowMeta.addValueMeta(field2);
    ValueMetaString field3 = new ValueMetaString("f3");
    inputRowMeta.addValueMeta(field3);

    IRowSet inputRowSet = null;
    inputRowSet = tmh.getMockInputRowSet(new Object[][] {{"A ", "B ", " C "}});
    inputRowSet.setRowMeta(inputRowMeta);

    // Create output rowset
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setDefault();
    List<ConcatField> fields = new ArrayList<>();
    ConcatField cf1 = new ConcatField();
    cf1.setName("f1");
    cf1.setType("String");
    fields.add(cf1);
    ConcatField cf2 = new ConcatField();
    cf2.setName("f2");
    cf2.setType("String");
    cf2.setTrimType("both");
    fields.add(cf2);
    ConcatField cf3 = new ConcatField();
    cf3.setName("f3");
    cf3.setType("String");
    cf3.setTrimType("both");
    fields.add(cf3);
    meta.setOutputFields(fields);

    ExtraFields extraFields = new ExtraFields();
    extraFields.setTargetFieldName("fOut");

    meta.setExtraFields(extraFields);

    ConcatFieldsData data = new ConcatFieldsData();
    ConcatFields cfTransform =
        new ConcatFields(tmh.transformMeta, meta, data, 0, tmh.pipelineMeta, tmh.pipeline);
    cfTransform.addRowSetToInputRowSets(inputRowSet);
    cfTransform.setInputRowMeta(inputRowMeta);

    cfTransform.init();

    // Verify field with trim type not specified is present
    // Use a simple collector instead of anonymous inner class
    TestRowCollector collector = new TestRowCollector();
    cfTransform.addRowListener(collector);
    assertDoesNotThrow(() -> cfTransform.processRow());

    // Verify the result
    assertEquals(1, collector.getRowsWritten().size());
    Object[] resultRow = collector.getRowsWritten().get(0);
    assertEquals("A ;B;C", resultRow[3]);
  }

  @Test
  void inlineHandoffDoesNotReuseOutputOrChangeInputMetadata() throws Exception {
    final var field = new ValueMetaString("source");
    field.setTrimType(IValueMeta.TRIM_TYPE_BOTH);
    final var sharedField = spy(field);
    final var inputMeta = new RowMeta();
    inputMeta.addValueMeta(sharedField);
    final Object[] firstRow = {" first "};
    final Object[] secondRow = {" second "};

    final var meta = new ConcatFieldsMeta();
    meta.setDefault();
    meta.getExtraFields().setTargetFieldName("joined");
    meta.getExtraFields().setRemoveSelectedFields(true);
    assertTrue(meta.supportsInlineChaining());

    final var transform =
        new ConcatFields(
            tmh.transformMeta, meta, new ConcatFieldsData(), 0, tmh.pipelineMeta, tmh.pipeline);
    transform.setInputRowMeta(inputMeta);
    transform.addRowSetToInputRowSets(tmh.getMockInputRowSet(firstRow, secondRow));
    when(tmh.iLogChannel.isRowLevel()).thenReturn(true);
    final List<Object[]> handedOff = new ArrayList<>();
    transform.addRowSetToOutputRowSets(
        new QueueRowSet() {
          @Override
          public boolean putRow(IRowMeta rowMeta, Object[] row) {
            assertEquals(1, rowMeta.size());
            assertEquals("joined", rowMeta.getValueMeta(0).getName());
            assertEquals(handedOff.isEmpty() ? " first " : " second ", row[0]);
            handedOff.add(row);
            row[0] = "consumed";
            return true;
          }
        });
    assertTrue(transform.init());

    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertNotSame(handedOff.get(0), handedOff.get(1));
    assertEquals("consumed", handedOff.get(0)[0]);
    assertEquals(" first ", firstRow[0]);
    assertEquals(" second ", secondRow[0]);
    assertEquals(IValueMeta.TRIM_TYPE_BOTH, sharedField.getTrimType());
    verify(sharedField, never()).setTrimType(anyInt());
    verify(tmh.iLogChannel).logRowlevel(contains(" first "));
    verify(tmh.iLogChannel).logRowlevel(contains(" second "));
  }

  /** Simple test row collector to avoid anonymous inner class compilation issues */
  private static class TestRowCollector extends RowAdapter {
    private final List<Object[]> rowsWritten = new ArrayList<>();

    @Override
    public void rowWrittenEvent(IRowMeta rowMeta, Object[] row) throws HopTransformException {
      rowsWritten.add(row);
    }

    public List<Object[]> getRowsWritten() {
      return rowsWritten;
    }
  }
}
