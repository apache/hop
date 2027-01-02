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

package org.apache.hop.pipeline.transforms.setvaluefield;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hop.core.QueueRowSet;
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

class SetValueFieldTest {
  private TransformMockHelper<SetValueFieldMeta, SetValueFieldData> helper;

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "SetValueField", SetValueFieldMeta.class, SetValueFieldData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void cleanUp() {
    helper.cleanUp();
  }

  @Test
  void appliesMappingsInOrderAndHandlesEofSeparately() throws Exception {
    final var meta = new SetValueFieldMeta();
    meta.getFields().add(new SetField("target", "source"));
    meta.getFields().add(new SetField("source", "target"));
    final var transform = transform(meta);
    final var output = new QueueRowSet();
    transform.addRowSetToOutputRowSets(output);

    assertTrue(meta.supportsInlineChaining());
    assertTrue(transform.processRow());
    assertArrayEquals(new Object[] {"new", "new"}, output.getRow());
    assertFalse(transform.processRow());
    assertTrue(output.isDone());
  }

  @Test
  void downstreamFailureIsNotDivertedAsASetValueFieldError() throws Exception {
    when(helper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    final var meta = new SetValueFieldMeta();
    meta.getFields().add(new SetField("target", "source"));
    final var transform = transform(meta);
    final var downstream = new HopTransformException("downstream failed");
    doThrow(downstream).when(transform).putRow(any(IRowMeta.class), any(Object[].class));

    assertSame(downstream, assertThrows(HopTransformException.class, transform::processRow));
    verify(transform, never()).putError(any(), any(), anyLong(), any(), any(), any());
  }

  private SetValueField transform(SetValueFieldMeta meta) throws HopException {
    final var transform =
        spy(
            new SetValueField(
                helper.transformMeta,
                meta,
                new SetValueFieldData(),
                0,
                helper.pipelineMeta,
                helper.pipeline));
    assertTrue(transform.init());
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("target"));
    rowMeta.addValueMeta(new ValueMetaString("source"));
    transform.setInputRowMeta(rowMeta);
    doReturn(new Object[] {"old", "new"}).doReturn(null).when(transform).getRow();
    return transform;
  }
}
