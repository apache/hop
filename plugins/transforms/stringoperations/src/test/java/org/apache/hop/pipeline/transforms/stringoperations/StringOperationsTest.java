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

package org.apache.hop.pipeline.transforms.stringoperations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.TrimWitness;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimCharacters;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Unit tests for {@link StringOperations}. */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class StringOperationsTest {
  private TransformMockHelper<StringOperationsMeta, StringOperationsData> mockHelper;

  @BeforeEach
  void setUp() {
    mockHelper =
        new TransformMockHelper<>(
            "STRING_OPERATIONS", StringOperationsMeta.class, StringOperationsData.class);
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
    when(mockHelper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  private static StringOperationsMeta.StringOperation operation(
      String inField, String outField, StringOperationsMeta.TrimType trimType) {
    StringOperationsMeta.StringOperation op = new StringOperationsMeta.StringOperation();
    op.setFieldInStream(inField);
    op.setFieldOutStream(outField);
    op.setTrimType(trimType);
    return op;
  }

  private static StringOperationsMeta.StringOperation operationWithDefaults(String inField) {
    return operation(inField, "", StringOperationsMeta.TrimType.NONE);
  }

  private Object[] processRows(StringOperationsMeta meta, RowMeta inputRowMeta, Object[] inputRow)
      throws HopException {
    return processRows(meta, inputRowMeta, inputRow, Map.of());
  }

  private Object[] processRows(
      StringOperationsMeta meta,
      RowMeta inputRowMeta,
      Object[] inputRow,
      Map<String, String> variables)
      throws HopException {
    StringOperationsData data = new StringOperationsData();
    StringOperations transform =
        new StringOperations(
            mockHelper.transformMeta, meta, data, 0, mockHelper.pipelineMeta, mockHelper.pipeline);
    variables.forEach(transform::setVariable);
    transform.setInputRowMeta(inputRowMeta);
    transform.addRowSetToInputRowSets(mockHelper.getMockInputRowSet(inputRow));
    QueueRowSet outputRowSet = new QueueRowSet();
    transform.addRowSetToOutputRowSets(outputRowSet);

    boolean hasMoreRows;
    do {
      hasMoreRows = transform.processRow();
    } while (hasMoreRows);

    return outputRowSet.getRow();
  }

  @Test
  void processRowReturnsFalseWhenNoInput() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsData data = new StringOperationsData();
    StringOperations transform =
        new StringOperations(
            mockHelper.transformMeta, meta, data, 0, mockHelper.pipelineMeta, mockHelper.pipeline);
    transform.addRowSetToInputRowSets(mockHelper.getMockInputRowSet());

    assertFalse(transform.processRow());
  }

  @Test
  void trimsBothSidesInPlace() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    meta.getOperations().add(operation("text", "", StringOperationsMeta.TrimType.BOTH));

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"  hello  "});

    assertEquals("hello", output[0]);
  }

  /** Trims the characters Hop trims everywhere, and only those. Issue #2836. */
  @ParameterizedTest
  @EnumSource(StringOperationsMeta.TrimType.class)
  void trimsTheHopSpacesOnly(StringOperationsMeta.TrimType trimType) throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    meta.getOperations().add(operation("text", "", trimType));
    meta.getOperations().add(operation("spaces", "", trimType));

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));
    inputRowMeta.addValueMeta(new ValueMetaString("spaces"));

    Object[] output =
        processRows(
            meta, inputRowMeta, new Object[] {TrimWitness.ALL.value(), TrimWitness.HOP_SPACES});

    int type = ValueMetaBase.getTrimTypeByCode(trimType.getCode());
    assertEquals(TrimWitness.ALL.trimmed(type), output[0]);
    assertEquals(
        trimType == StringOperationsMeta.TrimType.NONE ? TrimWitness.HOP_SPACES : "", output[1]);
  }

  @Test
  void convertsToUpperCaseInNewField() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setLowerUpper(StringOperationsMeta.LowerUpper.UPPER);
    op.setFieldOutStream("upper_text");
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"hello"});

    assertEquals("hello", output[0]);
    assertEquals("HELLO", output[1]);
  }

  @Test
  void leftPadsToConfiguredLengthInNewField() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setPaddingType(StringOperationsMeta.Padding.LEFT);
    op.setPadChar("#");
    op.setPadLen("8");
    op.setFieldOutStream("padded");
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"abc"});

    assertEquals("abc", output[0]);
    assertEquals("#####abc", output[1]);
  }

  @Test
  void resolvesVariablesInPadCharAndLength() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setPaddingType(StringOperationsMeta.Padding.RIGHT);
    op.setPadChar("${PAD_CHAR}");
    op.setPadLen("${PAD_LEN}");
    op.setFieldOutStream("padded");
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output =
        processRows(
            meta, inputRowMeta, new Object[] {"abc"}, Map.of("PAD_CHAR", "*", "PAD_LEN", "6"));

    assertEquals("abc***", output[1]);
  }

  @Test
  void appliesInitCapInPlace() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setInitCap(StringOperationsMeta.InitCap.YES);
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"hello world"});

    assertEquals(ValueDataUtil.initCap("hello world"), output[0]);
  }

  @Test
  void escapesXmlInNewField() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setMaskXml(StringOperationsMeta.MaskXml.ESCAPE_XML);
    op.setFieldOutStream("escaped");
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"a<b"});

    assertEquals("a<b", output[0]);
    assertEquals(Const.escapeXml("a<b"), output[1]);
  }

  @Test
  void keepsDigitsOnlyInNewField() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setDigits(StringOperationsMeta.Digits.DIGITS_ONLY);
    op.setFieldOutStream("digits");
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"a1b2c3"});

    assertEquals("123", output[1]);
  }

  @Test
  void removesCarriageReturnInPlace() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setRemoveSpecialChars(StringOperationsMeta.RemoveSpecialChars.CR);
    meta.getOperations().add(op);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"a\rb"});

    assertEquals("ab", output[0]);
  }

  @Test
  void appliesMultipleOperationsToDifferentFields() throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();

    StringOperationsMeta.StringOperation trimOp =
        operation("trimmed", "out_trim", StringOperationsMeta.TrimType.BOTH);
    meta.getOperations().add(trimOp);

    StringOperationsMeta.StringOperation upperOp = operationWithDefaults("upper_src");
    upperOp.setLowerUpper(StringOperationsMeta.LowerUpper.UPPER);
    upperOp.setFieldOutStream("out_upper");
    meta.getOperations().add(upperOp);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("trimmed"));
    inputRowMeta.addValueMeta(new ValueMetaString("upper_src"));

    Object[] output = processRows(meta, inputRowMeta, new Object[] {"  hello  ", "world"});

    assertEquals("  hello  ", output[0]);
    assertEquals("world", output[1]);
    assertEquals("hello", output[2]);
    assertEquals("WORLD", output[3]);
  }

  @Test
  void throwsWhenConfiguredFieldIsMissing() {
    StringOperationsMeta meta = new StringOperationsMeta();
    meta.getOperations().add(operation("missing", "", StringOperationsMeta.TrimType.BOTH));

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));

    assertThrows(
        HopTransformException.class, () -> processRows(meta, inputRowMeta, new Object[] {"value"}));
  }

  @Test
  void throwsWhenConfiguredFieldIsNotString() {
    StringOperationsMeta meta = new StringOperationsMeta();
    meta.getOperations().add(operation("number", "", StringOperationsMeta.TrimType.BOTH));

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaInteger("number"));

    assertThrows(
        HopTransformException.class, () -> processRows(meta, inputRowMeta, new Object[] {1L}));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.TrimType.class)
  void processStringTrimHandlesAllTrimTypes(StringOperationsMeta.TrimType trimType)
      throws Exception {
    String input = "  value  ";
    String expected =
        switch (trimType) {
          case RIGHT -> Const.rtrim(input);
          case LEFT -> Const.ltrim(input);
          case BOTH -> Const.trim(input);
          case NONE -> input;
        };
    assertEquals(expected, invokeStaticTrim(trimType, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.LowerUpper.class)
  void processStringLowerUpperHandlesAllCases(StringOperationsMeta.LowerUpper lowerUpper)
      throws Exception {
    String input = "AbC";
    String expected =
        switch (lowerUpper) {
          case LOWER -> "abc";
          case UPPER -> "ABC";
          case NONE -> input;
        };
    assertEquals(expected, invokeStaticLowerUpper(lowerUpper, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.Padding.class)
  void processStringPaddingHandlesAllCases(StringOperationsMeta.Padding padding) throws Exception {
    String input = "abc";
    String expected =
        switch (padding) {
          case LEFT -> Const.lpad(input, "*", 5);
          case RIGHT -> Const.rpad(input, "*", 5);
          case NONE -> input;
        };
    assertEquals(expected, invokeStaticPadding(padding, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.InitCap.class)
  void processStringInitCapHandlesAllCases(StringOperationsMeta.InitCap initCap) throws Exception {
    String input = "hello world";
    String expected =
        initCap == StringOperationsMeta.InitCap.YES ? ValueDataUtil.initCap(input) : input;
    assertEquals(expected, invokeStaticInitCap(initCap, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.MaskXml.class)
  void processStringMaskXmlHandlesAllCases(StringOperationsMeta.MaskXml maskXml) throws Exception {
    String input = "a<b&\"c";
    String expected =
        switch (maskXml) {
          case NONE -> input;
          case ESCAPE_XML -> Const.escapeXml(input);
          case CDATA -> Const.protectXmlCdata(input);
          case UNESCAPE_XML -> Const.unEscapeXml(input);
          case ESCAPE_HTML -> Const.escapeHtml(input);
          case UNESCAPE_HTML -> Const.unEscapeHtml(input);
          case ESCAPE_SQL -> Const.escapeSql(input);
        };
    assertEquals(expected, invokeStaticMaskXml(maskXml, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.Digits.class)
  void processStringDigitsHandlesAllCases(StringOperationsMeta.Digits digits) throws Exception {
    String input = "a1b2";
    String expected =
        switch (digits) {
          case NONE -> input;
          case DIGITS_ONLY -> Const.getDigitsOnly(input);
          case DIGITS_REMOVE -> Const.removeDigits(input);
        };
    assertEquals(expected, invokeStaticDigits(digits, input));
  }

  @ParameterizedTest
  @EnumSource(StringOperationsMeta.RemoveSpecialChars.class)
  void processStringRemoveSpecialCharactersHandlesAllCases(
      StringOperationsMeta.RemoveSpecialChars removeSpecialChars) throws Exception {
    String input = "a \r\n\tb";
    String expected =
        switch (removeSpecialChars) {
          case NONE -> input;
          case CR -> Const.removeCR(input);
          case LF -> Const.removeLF(input);
          case CRLF -> Const.removeCRLF(input);
          case TAB -> Const.removeTAB(input);
          case SPACE -> input.replace(" ", "");
        };
    assertEquals(expected, invokeStaticRemoveSpecialCharacters(removeSpecialChars, input));
  }

  @Test
  void processStringReturnsNullForNullInput() throws Exception {
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    assertNull(invokeProcessString(null, op));
  }

  @Test
  void processStringAppliesOperationsInConfiguredOrder() throws Exception {
    StringOperationsMeta.StringOperation op = operationWithDefaults("text");
    op.setTrimType(StringOperationsMeta.TrimType.BOTH);
    op.setLowerUpper(StringOperationsMeta.LowerUpper.UPPER);
    op.setPaddingType(StringOperationsMeta.Padding.RIGHT);
    op.setPadChar(" ");
    op.setPadLen("10");
    op.setInitCap(StringOperationsMeta.InitCap.YES);
    op.setMaskXml(StringOperationsMeta.MaskXml.NONE);
    op.setDigits(StringOperationsMeta.Digits.DIGITS_REMOVE);
    op.setRemoveSpecialChars(StringOperationsMeta.RemoveSpecialChars.SPACE);

    String input = "  ab12  ";
    String expected =
        Const.removeDigits(
            ValueDataUtil.initCap(Const.rpad(Const.trim(input).toUpperCase(), " ", 10)));

    assertNotNull(expected);
    assertEquals(expected.trim(), invokeProcessString(input, op));
  }

  private String invokeProcessString(String input, StringOperationsMeta.StringOperation operation)
      throws Exception {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsData data = new StringOperationsData();
    StringOperations transform =
        new StringOperations(
            mockHelper.transformMeta, meta, data, 0, mockHelper.pipelineMeta, mockHelper.pipeline);
    data.padChars = new String[] {operation.getPadChar()};
    data.padLens = new int[] {Const.toInt(operation.getPadLen(), -1)};
    Method method =
        StringOperations.class.getDeclaredMethod(
            "processString", String.class, StringOperationsMeta.StringOperation.class, int.class);
    method.setAccessible(true);
    try {
      return (String) method.invoke(transform, input, operation, 0);
    } catch (InvocationTargetException e) {
      throw new Exception(e.getCause());
    }
  }

  private static String invokeStaticTrim(StringOperationsMeta.TrimType trimType, String input)
      throws Exception {
    return invokeStatic("processStringTrim", trimType, input);
  }

  private static String invokeStaticLowerUpper(
      StringOperationsMeta.LowerUpper lowerUpper, String input) throws Exception {
    return invokeStatic("processStringLowerUpper", lowerUpper, input);
  }

  private static String invokeStaticPadding(StringOperationsMeta.Padding padding, String input)
      throws Exception {
    Method method =
        StringOperations.class.getDeclaredMethod(
            "processStringPadding",
            StringOperationsMeta.Padding.class,
            String.class,
            int.class,
            String.class);
    method.setAccessible(true);
    try {
      return (String) method.invoke(null, padding, "*", 5, input);
    } catch (InvocationTargetException e) {
      throw new Exception(e.getCause());
    }
  }

  private static String invokeStaticInitCap(StringOperationsMeta.InitCap initCap, String input)
      throws Exception {
    return invokeStatic("processStringInitCap", initCap, input);
  }

  private static String invokeStaticMaskXml(StringOperationsMeta.MaskXml maskXml, String input)
      throws Exception {
    return invokeStatic("processStringMaskXml", maskXml, input);
  }

  private static String invokeStaticDigits(StringOperationsMeta.Digits digits, String input)
      throws Exception {
    return invokeStatic("processStringDigits", digits, input);
  }

  private static String invokeStaticRemoveSpecialCharacters(
      StringOperationsMeta.RemoveSpecialChars removeSpecialChars, String input) throws Exception {
    return invokeStatic("processStringRemoveSpecialCharacters", removeSpecialChars, input);
  }

  private static String invokeStatic(String methodName, Object enumValue, String input)
      throws Exception {
    Method method =
        StringOperations.class.getDeclaredMethod(methodName, enumValue.getClass(), String.class);
    method.setAccessible(true);
    try {
      return (String) method.invoke(null, enumValue, input);
    } catch (InvocationTargetException e) {
      throw new Exception(e.getCause());
    }
  }

  @Test
  void nullAndEmptyInputsArePassedThroughByStaticHelpers() throws Exception {
    assertNull(invokeStaticTrim(StringOperationsMeta.TrimType.BOTH, null));
    assertEquals("", invokeStaticTrim(StringOperationsMeta.TrimType.BOTH, ""));
    assertArrayEquals(
        new Object[] {null, "", "   "},
        new Object[] {
          invokeStaticLowerUpper(StringOperationsMeta.LowerUpper.LOWER, null),
          invokeStaticLowerUpper(StringOperationsMeta.LowerUpper.LOWER, ""),
          invokeStaticLowerUpper(StringOperationsMeta.LowerUpper.LOWER, "   ")
        });
  }

  /** The characters whitespace without control characters removes, listed by hand. Issue #10025. */
  private static final String SPACES_NO_CONTROL =
      " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
          + "\u2028\u2029\u202f\u205f\u3000";

  private static final String CUSTOM = "0\"#\uD83D\uDE00";

  private static Set<Integer> codePoints(String characters) {
    Set<Integer> set = new HashSet<>();
    characters.codePoints().forEach(set::add);
    return set;
  }

  private static Set<Integer> expectedRemoved(TrimCharacters characters) {
    return switch (characters) {
      case WHITESPACE -> codePoints(TrimWitness.HOP_SPACES);
      case SPACES -> Set.of((int) ' ');
      case WHITESPACE_NO_CONTROL -> codePoints(SPACES_NO_CONTROL);
      case CUSTOM -> codePoints(CUSTOM);
    };
  }

  /**
   * Every code point of the basic plane, and one beyond it, at both ends of a value: each choice
   * removes its own characters and keeps every other one. Issue #10025.
   */
  @ParameterizedTest
  @EnumSource(TrimCharacters.class)
  void eachTrimCharactersChoiceRemovesItsCharactersOnly(TrimCharacters characters) {
    IntPredicate removes = characters.removes(CUSTOM);
    Set<Integer> expected = expectedRemoved(characters);
    int removed = 0;
    for (int i = 0; i <= 0x1F600; i = i == 0xFFFF ? 0x1F600 : i + 1) {
      if (i >= Character.MIN_SURROGATE && i <= Character.MAX_SURROGATE) {
        continue;
      }
      int c = i;
      String around = Character.toString(c);
      String value = around + around + "x" + around;
      String trimmed = StringOperations.processStringTrim(TrimType.BOTH, removes, value);
      if (expected.contains(c)) {
        assertEquals("x", trimmed, () -> String.format("U+%04X is removed", c));
        removed++;
      } else {
        assertEquals(value, trimmed, () -> String.format("U+%04X stays", c));
      }
    }
    assertEquals(expected.size(), removed);
  }

  static Stream<Arguments> trimCharactersCases() {
    return Stream.of(
        Arguments.of(TrimCharacters.SPACES, null, TrimType.BOTH, "  \tx\t  ", "\tx\t"),
        Arguments.of(TrimCharacters.SPACES, null, TrimType.LEFT, "  x  ", "x  "),
        Arguments.of(TrimCharacters.SPACES, null, TrimType.RIGHT, "  x  ", "  x"),
        Arguments.of(TrimCharacters.SPACES, null, TrimType.NONE, "  x  ", "  x  "),
        Arguments.of(TrimCharacters.SPACES, null, TrimType.BOTH, "\u00a0x\u00a0", "\u00a0x\u00a0"),
        Arguments.of(
            TrimCharacters.WHITESPACE_NO_CONTROL,
            null,
            TrimType.BOTH,
            "\u00a0 \tx\t \u3000",
            "\tx\t"),
        Arguments.of(
            TrimCharacters.WHITESPACE_NO_CONTROL, null, TrimType.BOTH, " \u00a0x\u2028\u202f", "x"),
        Arguments.of(
            TrimCharacters.WHITESPACE_NO_CONTROL,
            null,
            TrimType.BOTH,
            "\u001c x \r\n",
            "\u001c x \r\n"),
        Arguments.of(TrimCharacters.CUSTOM, "0", TrimType.LEFT, "000120", "120"),
        Arguments.of(TrimCharacters.CUSTOM, "0", TrimType.RIGHT, "000120", "00012"),
        Arguments.of(TrimCharacters.CUSTOM, "#-", TrimType.BOTH, "#-#abc-#", "abc"),
        Arguments.of(TrimCharacters.CUSTOM, "\"'", TrimType.BOTH, "\"'quoted'\"", "quoted"),
        Arguments.of(
            TrimCharacters.CUSTOM,
            "\uD83D\uDE00",
            TrimType.BOTH,
            "\uD83D\uDE00\uD83D\uDE00a\uD83D\uDE00",
            "a"),
        // Half of a pair is not the pair: the value keeps its emoji whole
        Arguments.of(
            TrimCharacters.CUSTOM, "\uD83D", TrimType.BOTH, "\uD83D\uDE00a", "\uD83D\uDE00a"),
        Arguments.of(TrimCharacters.CUSTOM, "x", TrimType.BOTH, "xxx", ""),
        Arguments.of(TrimCharacters.CUSTOM, "", TrimType.BOTH, " x ", " x "),
        Arguments.of(TrimCharacters.CUSTOM, null, TrimType.BOTH, " x ", " x "),
        Arguments.of(TrimCharacters.CUSTOM, "0", TrimType.NONE, "0x0", "0x0"),
        Arguments.of(TrimCharacters.CUSTOM, "${CHARS}", TrimType.LEFT, "#0#12", "12"),
        Arguments.of(TrimCharacters.WHITESPACE, "0", TrimType.BOTH, "\u00a0\t0x0\t\u00a0", "0x0"),
        Arguments.of(null, "0", TrimType.BOTH, "\u00a0\t0x0\t\u00a0", "0x0"));
  }

  /** The chosen characters, through the transform, in place and in a new field. Issue #10025. */
  @ParameterizedTest
  @MethodSource("trimCharactersCases")
  void trimsTheChosenCharacters(
      TrimCharacters characters, String custom, TrimType trimType, String value, String expected)
      throws HopException {
    StringOperationsMeta meta = new StringOperationsMeta();
    StringOperationsMeta.StringOperation inPlace = operation("text", "", trimType);
    inPlace.setTrimCharacters(characters);
    inPlace.setTrimCustomCharacters(custom);
    StringOperationsMeta.StringOperation copy = new StringOperationsMeta.StringOperation(inPlace);
    copy.setFieldInStream("other");
    copy.setFieldOutStream("trimmed");
    meta.getOperations().add(inPlace);
    meta.getOperations().add(copy);

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));
    inputRowMeta.addValueMeta(new ValueMetaString("other"));

    Object[] output =
        processRows(meta, inputRowMeta, new Object[] {value, value}, Map.of("CHARS", "#0"));

    assertEquals(expected, output[0]);
    assertEquals(value, output[1]);
    assertEquals(expected, output[2]);
  }

  /**
   * A transform saved before the choice existed trims what it trimmed before, with every trim type.
   * Issue #10025.
   */
  @ParameterizedTest
  @EnumSource(TrimType.class)
  void anOlderTransformTrimsAsBefore(TrimType trimType) throws Exception {
    String xml =
        "<transform><fields><field><in_stream_name>text</in_stream_name>"
            + "<out_stream_name/><trim_type>"
            + trimType.getCode()
            + "</trim_type></field></fields></transform>";
    StringOperationsMeta meta = new StringOperationsMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(xml, "transform"),
        StringOperationsMeta.class,
        meta,
        new MemoryMetadataProvider());

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("text"));
    Object[] output = processRows(meta, inputRowMeta, new Object[] {TrimWitness.ALL.value()});

    assertEquals(TrimWitness.ALL.trimmed(trimType.getType()), output[0]);
  }
}
