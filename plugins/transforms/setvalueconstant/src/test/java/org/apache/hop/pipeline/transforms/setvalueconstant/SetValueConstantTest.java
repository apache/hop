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

package org.apache.hop.pipeline.transforms.setvalueconstant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.Collections;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests for "Set field value to a constant" transform
 *
 * @see SetValueConstant
 */
class SetValueConstantTest {
  private TransformMockHelper<SetValueConstantMeta, SetValueConstantData> smh;

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeAll
  static void initEnvironment() throws HopException {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    smh =
        new TransformMockHelper<>(
            "SetValueConstant", SetValueConstantMeta.class, SetValueConstantData.class);
    when(smh.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(smh.iLogChannel);
  }

  @AfterEach
  void cleanUp() {
    smh.cleanUp();
  }

  @Test
  void testUpdateField() throws Exception {
    SetValueConstant transform =
        new SetValueConstant(
            smh.transformMeta,
            smh.iTransformMeta,
            smh.iTransformData,
            0,
            smh.pipelineMeta,
            smh.pipeline);

    IValueMeta valueMeta = new ValueMetaString("Field1");
    valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(valueMeta);

    SetValueConstantMeta.Field field = new SetValueConstantMeta.Field();
    field.setFieldName("Field Name");
    field.setEmptyString(true);
    field.setReplaceMask("Replace Mask");
    field.setReplaceValue("Replace Value");

    doReturn(Collections.singletonList(field)).when(smh.iTransformMeta).getFields();
    doReturn(rowMeta).when(smh.iTransformData).getConvertRowMeta();
    doReturn(rowMeta).when(smh.iTransformData).getOutputRowMeta();
    doReturn(1).when(smh.iTransformData).getFieldnr();
    doReturn(new int[] {0}).when(smh.iTransformData).getFieldnrs();
    doReturn(new String[] {"foo"}).when(smh.iTransformData).getRealReplaceByValues();

    transform.init();

    Method m = SetValueConstant.class.getDeclaredMethod("updateField", Object[].class);
    m.setAccessible(true);

    Object[] row = {null};
    m.invoke(transform, new Object[] {row});

    assertEquals("foo", valueMeta.getString(row[0]));
  }

  @Test
  void emptyVariableIsNull() throws Exception {
    assertNull(replace(new ValueMetaString("f"), "old", "${EMPTY}", true, false));
    assertNull(replace(new ValueMetaInteger("f"), 1L, "${EMPTY}", true, false));
  }

  @Test
  void blankValueIsNull() throws Exception {
    assertNull(replace(new ValueMetaString("f"), "old", "", false, false));
    assertNull(replace(new ValueMetaString("f"), "old", "", true, false));
    assertNull(replace(new ValueMetaString("f"), "old", null, false, false));
  }

  @Test
  void setEmptyStringGivesAnEmptyString() throws Exception {
    assertEquals("", replace(new ValueMetaString("f"), "old", "", false, true));
    assertEquals("", replace(new ValueMetaString("f"), "old", "${EMPTY}", true, true));
  }

  @Test
  void filledValueIsSet() throws Exception {
    assertEquals("new", replace(new ValueMetaString("f"), "old", "${FILLED}", true, false));
    assertEquals("${EMPTY}", replace(new ValueMetaString("f"), "old", "${EMPTY}", false, false));
    assertEquals(" ", replace(new ValueMetaString("f"), "old", " ", false, false));
  }

  /** Runs one row with one field through the transform and returns the value of that field. */
  private Object replace(
      IValueMeta valueMeta,
      Object oldValue,
      String replaceValue,
      boolean usingVariables,
      boolean emptyString)
      throws Exception {
    SetValueConstantMeta.Field field = new SetValueConstantMeta.Field();
    field.setFieldName(valueMeta.getName());
    field.setReplaceValue(replaceValue);
    field.setEmptyString(emptyString);
    SetValueConstantMeta meta = new SetValueConstantMeta();
    meta.setUsingVariables(usingVariables);
    meta.getFields().add(field);

    when(smh.pipeline.isRunning()).thenReturn(true);
    SetValueConstant transform =
        new SetValueConstant(
            smh.transformMeta, meta, new SetValueConstantData(), 0, smh.pipelineMeta, smh.pipeline);
    transform.setVariable("EMPTY", "");
    transform.setVariable("FILLED", "new");
    transform.init();

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(valueMeta);
    transform.setInputRowMeta(rowMeta);
    transform.addRowSetToInputRowSets(smh.getMockInputRowSet(new Object[][] {{oldValue}}));
    IRowSet output = new QueueRowSet();
    transform.addRowSetToOutputRowSets(output);

    while (transform.processRow()) {
      // Process all rows
    }
    assertEquals(0, transform.getErrors());
    return output.getRow()[0];
  }
}
