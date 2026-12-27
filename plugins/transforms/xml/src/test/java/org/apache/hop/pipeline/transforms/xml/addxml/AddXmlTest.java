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
package org.apache.hop.pipeline.transforms.xml.addxml;

import static java.util.Arrays.asList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AddXmlTest {

  private TransformMockHelper<AddXmlMeta, AddXmlData> transformMockHelper;

  @BeforeEach
  void setup() throws Exception {
    HopEnvironment.init();
    XmlField field = mock(XmlField.class);
    when(field.getElementName()).thenReturn("ADDXML_TEST");
    when(field.isAttribute()).thenReturn(true);

    transformMockHelper =
        new TransformMockHelper<>("ADDXML_TEST", AddXmlMeta.class, AddXmlData.class);
    doReturn(transformMockHelper.iLogChannel)
        .when(transformMockHelper.logChannelFactory)
        .create(any(), any(ILoggingObject.class));

    when(transformMockHelper.pipeline.isRunning()).thenReturn(true);
    when(transformMockHelper.iTransformMeta.getOutputFields())
        .thenReturn(new ArrayList<>(List.of(field)));
    when(transformMockHelper.iTransformMeta.getOmitDetails())
        .thenReturn(new AddXmlMeta.OmitDetails());
    when(transformMockHelper.iTransformMeta.getRootNode()).thenReturn("ADDXML_TEST");
  }

  @AfterEach
  void tearDown() {
    transformMockHelper.cleanUp();
  }

  @Test
  void testProcessRow() throws HopException {
    AddXml addXML =
        new AddXml(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    addXML.init();
    addXML.setInputRowSets(asList(createSourceRowSet("ADDXML_TEST")));

    assertTrue(addXML.processRow());
    assertEquals(0, addXML.getErrors());
    assertTrue(addXML.getLinesWritten() > 0);
  }

  @Test
  void emitsSerializedXmlAndPropagatesDownstreamFailureUnchanged() throws Exception {
    final var meta = new AddXmlMeta();
    meta.setRootNode("record");
    meta.setValueName("xml");
    meta.getOmitDetails().setOmittingXmlHeader(true);
    final var field = new XmlField();
    field.setFieldName("name");
    meta.getOutputFields().add(field);
    final var transform =
        spy(
            new AddXml(
                transformMockHelper.transformMeta,
                meta,
                new AddXmlData(),
                0,
                transformMockHelper.pipelineMeta,
                transformMockHelper.pipeline));
    assertTrue(transform.init());
    final var inputMeta = new RowMeta();
    inputMeta.addValueMeta(new ValueMetaString("name"));
    transform.setInputRowMeta(inputMeta);
    doReturn(new Object[] {"A&B"}).when(transform).getRow();
    final var downstream = new HopTransformException("downstream failed");
    doAnswer(
            invocation -> {
              final IRowMeta outputMeta = invocation.getArgument(0);
              final Object[] output = invocation.getArgument(1);
              assertEquals("xml", outputMeta.getValueMeta(1).getName());
              assertEquals("A&B", output[0]);
              assertEquals("<record><name>A&amp;B</name></record>", output[1]);
              throw downstream;
            })
        .when(transform)
        .putRow(any(IRowMeta.class), any(Object[].class));

    assertTrue(meta.supportsInlineChaining());
    assertSame(downstream, assertThrows(HopTransformException.class, transform::processRow));
  }

  private IRowSet createSourceRowSet(String source) {
    IRowSet sourceRowSet = transformMockHelper.getMockInputRowSet(new String[] {source});
    IRowMeta sourceRowMeta = mock(IRowMeta.class);
    when(sourceRowMeta.getFieldNames()).thenReturn(new String[] {source});
    when(sourceRowSet.getRowMeta()).thenReturn(sourceRowMeta);

    return sourceRowSet;
  }
}
