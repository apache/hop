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

package org.apache.hop.pipeline.transforms.ifnull;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for IfNull transform */
class IfNullTest {
  TransformMockHelper<IfNullMeta, IfNullData> smh;

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeAll
  static void beforeClass() throws HopException {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    smh = new TransformMockHelper<>("Field IfNull processor", IfNullMeta.class, IfNullData.class);
    when(smh.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(smh.iLogChannel);
    when(smh.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void clean() throws SecurityException, IllegalArgumentException {
    smh.cleanUp();
  }

  private IRowSet buildInputRowSet(Object... row) {
    return smh.getMockInputRowSet(new Object[][] {row});
  }

  private IfNullMeta mockProcessRowMeta() throws HopTransformException {
    IfNullMeta processRowMeta = smh.iTransformMeta;
    doReturn(createFields("null-field", "empty-field", "space-field"))
        .when(processRowMeta)
        .getFields();
    doReturn("replace-value").when(processRowMeta).getReplaceAllByValue();
    doCallRealMethod()
        .when(processRowMeta)
        .getFields(
            any(IRowMeta.class),
            anyString(),
            any(IRowMeta[].class),
            any(TransformMeta.class),
            any(IVariables.class),
            any(IHopMetadataProvider.class));
    return processRowMeta;
  }

  private static List<Field> createFields(String... fieldNames) {
    List<Field> fields = new ArrayList<>();
    for (String fieldName : fieldNames) {
      Field field = new Field();
      field.setName(fieldName);
      fields.add(field);
    }
    return fields;
  }

  private RowMeta buildInputRowMeta(IValueMeta... iValueMeta) {
    RowMeta inputRowMeta = new RowMeta();
    for (IValueMeta iValuMetaInterface : iValueMeta) {
      inputRowMeta.addValueMeta(iValuMetaInterface);
    }
    return inputRowMeta;
  }

  @Test
  void testStringEmptyIsNull() throws HopException {
    System.setProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "N");
    IfNull transform =
        new IfNull(
            smh.transformMeta,
            mockProcessRowMeta(),
            smh.iTransformData,
            0,
            smh.pipelineMeta,
            smh.pipeline);
    transform.init();
    final RowMeta inputRowMeta =
        buildInputRowMeta( //
            new ValueMetaString("some-field"), //
            new ValueMetaString("null-field"), //
            new ValueMetaString("empty-field"), //
            new ValueMetaString("space-field"), //
            new ValueMetaString("another-field") //
            );
    transform.setInputRowMeta(inputRowMeta);

    final Object[] inputRow = {"value1", null, "", "    ", "value5"};
    final Object[] expectedRow = {"value1", "replace-value", "replace-value", "    ", "value5"};

    transform.addRowSetToInputRowSets(buildInputRowSet(inputRow));
    transform.addRowSetToOutputRowSets(new QueueRowSet());

    boolean hasMoreRows;
    do {
      hasMoreRows = transform.processRow();
    } while (hasMoreRows);

    IRowSet outputRowSet = transform.getOutputRowSets().get(0);

    assertRowSetMatches("", expectedRow, outputRowSet);
  }

  @Test
  void testStringEmptyIsNotNull() throws HopException {
    System.setProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "Y");
    IfNull transform =
        new IfNull(
            smh.transformMeta,
            mockProcessRowMeta(),
            smh.iTransformData,
            0,
            smh.pipelineMeta,
            smh.pipeline);
    transform.init();
    final RowMeta inputRowMeta =
        buildInputRowMeta( //
            new ValueMetaString("some-field"), //
            new ValueMetaString("null-field"), //
            new ValueMetaString("empty-field"), //
            new ValueMetaString("space-field"), //
            new ValueMetaString("another-field") //
            );
    transform.setInputRowMeta(inputRowMeta);

    final Object[] inputRow = {"value1", null, "", "    ", "value5"};
    final Object[] expectedRow = {"value1", "replace-value", "", "    ", "value5"};

    transform.addRowSetToInputRowSets(buildInputRowSet(inputRow));
    transform.addRowSetToOutputRowSets(new QueueRowSet());

    boolean hasMoreRows;
    do {
      hasMoreRows = transform.processRow();
    } while (hasMoreRows);

    IRowSet outputRowSet = transform.getOutputRowSets().get(0);

    assertRowSetMatches("", expectedRow, outputRowSet);
  }

  @Test
  void localConversionFailureGoesToErrorHopAndProcessingContinues() throws HopException {
    final var output = new QueueRowSet();
    final var rejected = new QueueRowSet();
    final var errorTarget = mock(TransformMeta.class);
    when(errorTarget.getName()).thenReturn("rejected");
    final var errorMeta = new TransformErrorMeta(smh.transformMeta, errorTarget);
    errorMeta.setEnabled(true);
    errorMeta.setErrorDescriptionsValueName("description");
    errorMeta.setErrorCodesValueName("code");
    when(smh.transformMeta.getTransformErrorMeta()).thenReturn(errorMeta);
    when(smh.transformMeta.isDoingErrorHandling()).thenReturn(true);
    output.setThreadNameFromToCopy("IfNull", 0, "accepted", 0);
    rejected.setThreadNameFromToCopy("IfNull", 0, "rejected", 0);

    final var meta = new IfNullMeta();
    meta.setReplaceAllByValue("not an integer");
    final var transform =
        new IfNull(smh.transformMeta, meta, new IfNullData(), 0, smh.pipelineMeta, smh.pipeline);
    assertTrue(transform.init());
    transform.setInputRowMeta(buildInputRowMeta(new ValueMetaInteger("i")));
    transform.addRowSetToInputRowSets(
        smh.getMockInputRowSet(new Object[] {null}, new Object[] {3L}));
    transform.setOutputRowSets(new ArrayList<>(List.of(output, rejected)));
    transform.identifyErrorOutput();

    assertTrue(transform.processRow());
    assertNull(output.getRow());
    final var errorRow = rejected.getRow();
    assertNotNull(errorRow);
    assertNull(errorRow[0]);
    assertTrue(errorRow[1].toString().contains("not an integer"));
    assertEquals("IFNULL001", errorRow[2]);
    assertEquals(1, transform.getLinesRejected());

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());
    assertEquals(3L, output.getRow()[0]);
    assertEquals(0, transform.getErrors());
    assertNull(rejected.getRow());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void downstreamFailureEscapesWithoutLocalErrorHandling(boolean errorHandling)
      throws HopException {
    when(smh.transformMeta.isDoingErrorHandling()).thenReturn(errorHandling);
    final var meta = new IfNullMeta();
    meta.setReplaceAllByValue("7");
    assertTrue(meta.supportsInlineChaining());
    final var transform =
        spy(
            new IfNull(
                smh.transformMeta, meta, new IfNullData(), 0, smh.pipelineMeta, smh.pipeline));
    assertTrue(transform.init());
    transform.setInputRowMeta(buildInputRowMeta(new ValueMetaInteger("i")));
    final Object[] input = {null};
    transform.addRowSetToInputRowSets(buildInputRowSet(input));
    final var downstreamFailure = new HopTransformException("downstream failure");
    doThrow(downstreamFailure).when(transform).putRow(any(), any());

    assertSame(downstreamFailure, assertThrows(HopTransformException.class, transform::processRow));
    assertEquals(7L, input[0]);
    assertEquals(0, transform.getErrors());
    assertEquals(0, transform.getLinesRejected());
  }

  /** The three ways to pick what is replaced. */
  private enum Mode {
    FIELDS,
    TYPES,
    ALL
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void emptyReplacementIsNull(Mode mode) throws HopException {
    for (String value : new String[] {"${EMPTY}", "", null}) {
      assertArrayEquals(new Object[] {null, null}, replaceNulls(mode, value, false));
    }
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void setEmptyStringGivesAnEmptyString(Mode mode) throws HopException {
    assertEquals("", replaceNulls(mode, "${EMPTY}", true)[0]);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void filledReplacementIsSet(Mode mode) throws HopException {
    assertArrayEquals(new Object[] {"7", 7L}, replaceNulls(mode, "${FILLED}", false));
  }

  /** Runs a row with a null String and a null Integer through the transform. */
  private Object[] replaceNulls(Mode mode, String value, boolean setEmptyString)
      throws HopException {
    IfNullMeta meta = new IfNullMeta();
    switch (mode) {
      case FIELDS -> {
        meta.setSelectFields(true);
        meta.setFields(createFields("s", "i"));
        for (Field field : meta.getFields()) {
          field.setValue(value);
          field.setSetEmptyString(setEmptyString);
        }
      }
      case TYPES -> {
        meta.setSelectValuesType(true);
        List<ValueType> valueTypes = new ArrayList<>();
        for (String name : new String[] {"String", "Integer"}) {
          ValueType valueType = new ValueType();
          valueType.setName(name);
          valueType.setValue(value);
          valueType.setSetEmptyString(setEmptyString);
          valueTypes.add(valueType);
        }
        meta.setValueTypes(valueTypes);
      }
      case ALL -> {
        meta.setReplaceAllByValue(value);
        meta.setSetEmptyStringAll(setEmptyString);
      }
    }

    IfNull transform =
        new IfNull(smh.transformMeta, meta, new IfNullData(), 0, smh.pipelineMeta, smh.pipeline);
    transform.setVariable("EMPTY", "");
    transform.setVariable("FILLED", "7");
    transform.init();
    transform.setInputRowMeta(
        buildInputRowMeta(new ValueMetaString("s"), new ValueMetaInteger("i")));
    transform.addRowSetToInputRowSets(buildInputRowSet(null, null));
    IRowSet output = new QueueRowSet();
    transform.addRowSetToOutputRowSets(output);

    while (transform.processRow()) {
      // Process all rows
    }
    assertEquals(0, transform.getErrors());
    return output.getRow();
  }

  private void assertRowSetMatches(String msg, Object[] expectedRow, IRowSet outputRowSet) {
    Object[] actualRow = outputRowSet.getRow();
    assertEquals(
        expectedRow.length,
        outputRowSet.getRowMeta().size(),
        msg + ". Output row is of an unexpected length");

    for (int i = 0; i < expectedRow.length; i++) {
      assertEquals(expectedRow[i], actualRow[i], msg + ". Unexpected output value at index " + i);
    }
  }
}
