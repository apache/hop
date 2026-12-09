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

package org.apache.hop.pipeline.transforms.regexeval;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RegexEvalUnitTest {
  private TransformMockHelper<RegexEvalMeta, RegexEvalData> transformMockHelper;

  @BeforeEach
  void setup() {
    transformMockHelper =
        new TransformMockHelper<>("REGEX EVAL TEST", RegexEvalMeta.class, RegexEvalData.class);
    when(transformMockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(transformMockHelper.iLogChannel);
    when(transformMockHelper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    transformMockHelper.cleanUp();
  }

  @Test
  void testOutputIsMuchBiggerThanInputDoesntThrowArrayIndexOutOfBounds() throws HopException {
    RegexEval regexEval =
        new RegexEval(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    when(transformMockHelper.iTransformMeta.isAllowingCaptureGroups()).thenReturn(true);
    List<RegexEvalMeta.RegexField> fields = new ArrayList<>();
    String[] outFields = {"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"};
    for (String outField : outFields) {
      RegexEvalMeta.RegexField field = new RegexEvalMeta.RegexField();
      fields.add(field);
      field.setFieldName(outField);
    }
    when(transformMockHelper.iTransformMeta.getRegexFields()).thenReturn(fields);
    when(transformMockHelper.iTransformMeta.getMatcher()).thenReturn("\\.+");
    transformMockHelper.iTransformData.pattern =
        Pattern.compile("(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)");
    Object[] inputRow = {};
    IRowSet inputRowSet = transformMockHelper.getMockInputRowSet(inputRow);
    IRowMeta mockInputRowMeta = mock(IRowMeta.class);
    IRowMeta mockOutputRoMeta = mock(IRowMeta.class);
    when(mockOutputRoMeta.size()).thenReturn(outFields.length);
    when(mockInputRowMeta.size()).thenReturn(0);
    when(inputRowSet.getRowMeta()).thenReturn(mockInputRowMeta);
    when(mockInputRowMeta.clone()).thenReturn(mockOutputRoMeta);
    when(mockInputRowMeta.isNull(any(Object[].class), anyInt())).thenReturn(true);
    regexEval.addRowSetToInputRowSets(inputRowSet);

    // The row is written with room for all eleven capture group fields, then the input ends
    assertTrue(regexEval.processRow());
    assertEquals(1, regexEval.getLinesWritten());
    assertFalse(regexEval.processRow());
  }
}
