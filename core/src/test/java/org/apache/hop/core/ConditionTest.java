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

package org.apache.hop.core;

import static org.apache.hop.core.Condition.Function;
import static org.apache.hop.core.Condition.Operator;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Date;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.core.util.TestUtil;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

@ExtendWith(RestoreHopEnvironmentExtension.class)
class ConditionTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    TestUtil.registerTestPluginTypes();
  }

  @Test
  void testNegatedTrueFuncEvaluatesAsFalse() throws Exception {
    String left = "test_filed";
    String right = "test_value";
    Function func = Function.TRUE;
    boolean negate = true;

    Condition condition = new Condition(negate, left, func, right, null);
    assertFalse(condition.evaluate(new RowMeta(), new Object[] {"test"}));
  }

  @Test
  void testCacheInvalidationTest() throws Exception {
    IRowMeta rowMeta1 = new RowMeta();
    rowMeta1.addValueMeta(new ValueMetaNumber("name1"));
    rowMeta1.addValueMeta(new ValueMetaNumber("name2"));
    rowMeta1.addValueMeta(new ValueMetaNumber("name3"));

    IRowMeta rowMeta2 = new RowMeta();
    rowMeta2.addValueMeta(new ValueMetaNumber("name2"));
    rowMeta2.addValueMeta(new ValueMetaNumber("name1"));
    rowMeta2.addValueMeta(new ValueMetaNumber("name3"));

    String left = "name1";
    String right = "name3";
    Condition condition = new Condition(left, Function.EQUAL, right, null);

    assertTrue(condition.evaluate(rowMeta1, new Object[] {1.0, 2.0, 1.0}));
    assertTrue(condition.evaluate(rowMeta2, new Object[] {2.0, 1.0, 1.0}));
  }

  @Test
  void testNullLessThanNumberEvaluatesAsFalse() throws Exception {
    IRowMeta rowMeta1 = new RowMeta();
    rowMeta1.addValueMeta(new ValueMetaInteger("name1"));

    String left = "name1";
    ValueMetaAndData rightExact = new ValueMetaAndData(new ValueMetaInteger("name1"), -10L);

    Condition condition = new Condition(left, Function.SMALLER, null, rightExact);
    assertFalse(condition.evaluate(rowMeta1, new Object[] {null, "test"}));

    condition = new Condition(left, Function.SMALLER_EQUAL, null, rightExact);
    assertFalse(condition.evaluate(rowMeta1, new Object[] {null, "test"}));
  }

  @Test
  void testSerialization() throws Exception {
    Document document = XmlHandler.loadXmlFile(getClass().getResourceAsStream("/condition.xml"));
    Node node = XmlHandler.getSubNode(document, Condition.XML_TAG);

    Condition condition = new Condition(node);

    assertNotNull(condition);
    assertEquals(2, condition.getChildren().size());
    Condition c1 = condition.getChildren().get(0);
    assertEquals("stateCode", c1.getLeftValueName());
    assertEquals("FL", c1.getRightValueString());

    Condition c2 = condition.getChildren().get(1);
    assertEquals("housenr", c2.getLeftValueName());
    assertEquals("100", c2.getRightValueString());
  }

  @Test
  void testSerialization2() throws Exception {
    Document document = XmlHandler.loadXmlFile(getClass().getResourceAsStream("/condition2.xml"));
    Node node = XmlHandler.getSubNode(document, Condition.XML_TAG);

    Condition condition = new Condition(node);

    assertNotNull(condition);
    assertEquals(0, condition.getChildren().size());

    assertEquals("id1", condition.getLeftValueName());
    assertEquals("rangeStart", condition.getRightValueName());
    assertNull(condition.getRightValue());
    assertEquals(Function.LARGER_EQUAL, condition.getFunction());
  }

  /**
   * Issue #8596: an empty {@code <rightvalue/>} tag loads as an empty string, which must still be
   * treated as "compare with the constant" and not as a field named "".
   */
  @Test
  void emptyRightValueNameShowsConstant() throws Exception {
    String xml =
        "<condition>"
            + "<negated>N</negated>"
            + "<leftvalue>deviation</leftvalue>"
            + "<function>&lt;</function>"
            + "<rightvalue/>"
            + "<value>"
            + "<name>constant</name>"
            + "<type>Number</type>"
            + "<text>-0.1</text>"
            + "<length>-1</length>"
            + "<precision>-1</precision>"
            + "<isnull>N</isnull>"
            + "</value>"
            + "</condition>";
    Condition condition = new Condition(xml);

    assertTrue(condition.toString().contains("deviation < [-0.1]"), condition.toString());
    assertEquals(1, condition.getUsedFields().length);
    assertEquals("deviation", condition.getUsedFields()[0]);
  }

  @Test
  void dateConstantWithMatchingMaskEvaluates() throws Exception {
    Condition condition = dateLessThanConstant("2022-01-01", "yyyy-MM-dd");
    assertDateLessThan(condition);
  }

  @Test
  void dateConstantWithLegacyCompatibleTextEvaluates() throws Exception {
    // Issue #3051: text stored in the canonical Hop date format, mask is the user format.
    Condition condition = dateLessThanConstant("2022/01/01 00:00:00.000", "yyyy-MM-dd");
    assertDateLessThan(condition);
  }

  @Test
  void dateConstantXmlRoundTripKeepsCustomMask() throws Exception {
    SimpleDateFormat iso = isoDate();
    ValueMetaDate dateMeta = new ValueMetaDate("constant");
    dateMeta.setConversionMask("yyyy-MM-dd");
    Condition original =
        new Condition(
            "date",
            Function.SMALLER,
            null,
            new ValueMetaAndData(dateMeta, iso.parse("2022-01-01")));

    Condition copy = new Condition(original.getXml());
    assertEquals("yyyy-MM-dd", copy.getRightValue().getMask());
    assertDateLessThan(copy);
  }

  @Test
  void dateConstantConstructorTextIsParseable() throws Exception {
    SimpleDateFormat iso = isoDate();
    Date date = iso.parse("2022-01-01");
    ValueMetaDate dateMeta = new ValueMetaDate("constant");
    dateMeta.setConversionMask("yyyy-MM-dd");

    Condition.CValue value = new Condition.CValue(new ValueMetaAndData(dateMeta, date));
    assertEquals("yyyy-MM-dd", value.getMask());
    assertInstanceOf(Date.class, value.createValueData());
  }

  @Test
  void dateConstantPersistsDefaultMaskWhenMissing() throws Exception {
    Date date = isoDate().parse("2022-01-01");
    Condition.CValue value =
        new Condition.CValue(new ValueMetaAndData(new ValueMetaDate("constant"), date));
    assertEquals(ValueMetaBase.DEFAULT_DATE_FORMAT_MASK, value.getMask());
    assertInstanceOf(Date.class, value.createValueData());
  }

  @Test
  void timestampConstantWithLegacyCompatibleTextConverts() throws Exception {
    Condition.CValue value = new Condition.CValue();
    value.setName("constant");
    value.setType("Timestamp");
    value.setText("2022/01/01 12:34:56.789");
    value.setMask("yyyy-MM-dd HH:mm:ss.SSS");
    value.setNullValue(false);
    value.setLength(-1);
    value.setPrecision(-1);

    assertNotNull(value.createValueData());
  }

  @Test
  void timestampConstantConstructorTextIsParseable() throws Exception {
    ValueMetaTimestamp timestampMeta = new ValueMetaTimestamp("constant");
    timestampMeta.setConversionMask("yyyy-MM-dd HH:mm:ss.SSS");
    Timestamp timestamp = Timestamp.valueOf("2022-01-01 12:34:56.789");

    Condition.CValue value = new Condition.CValue(new ValueMetaAndData(timestampMeta, timestamp));
    assertEquals("yyyy-MM-dd HH:mm:ss.SSS", value.getMask());
    assertNotNull(value.createValueData());
  }

  @Test
  void nullDateConstantStaysNull() throws Exception {
    Condition.CValue value =
        new Condition.CValue(new ValueMetaAndData(new ValueMetaDate("constant"), null));
    assertTrue(value.isNullValue());
    assertNull(value.createValueData());
  }

  @Test
  void unparseableDateConstantStillFails() {
    Condition.CValue value = new Condition.CValue();
    value.setName("constant");
    value.setType("Date");
    value.setText("not-a-date");
    value.setMask("yyyy-MM-dd");
    value.setNullValue(false);
    value.setLength(-1);
    value.setPrecision(-1);

    assertThrows(HopException.class, value::createValueData);
  }

  @Test
  void integerAndBigNumberConstantsStillConvert() throws Exception {
    Condition.CValue integer =
        new Condition.CValue(new ValueMetaAndData(new ValueMetaInteger("constant"), 100L));
    assertEquals(100L, integer.createValueData());

    Condition.CValue bigNumber =
        new Condition.CValue(
            new ValueMetaAndData(new ValueMetaBigNumber("constant"), new BigDecimal("123.45")));
    assertEquals(0, new BigDecimal("123.45").compareTo((BigDecimal) bigNumber.createValueData()));
  }

  /**
   * Regression for #5598: a Number constant stored as {@code 0.0} must compare as a number even
   * when the JVM decimal separator is not a dot. The conversion error names the temporary string
   * value meta ({@code constant String}).
   */
  @Test
  void dotDecimalNumberConstantComparesAgainstNumericField() throws Exception {
    Condition condition = numberGreaterThan("0.0", null);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaNumber("amount"));

    assertEquals(0.0d, (Double) condition.getRightValue().createValueData(), 0.0d);
    assertTrue(condition.evaluate(rowMeta, new Object[] {1.0d}));
    assertFalse(condition.evaluate(rowMeta, new Object[] {0.0d}));
    assertFalse(condition.evaluate(rowMeta, new Object[] {-1.0d}));
    assertEquals(
        10.5d, (Double) numberGreaterThan("10.5", "#.#").getRightValue().createValueData(), 0.0d);
  }

  @Test
  void dotDecimalNumberConstantParsesWhenDecimalSymbolIsComma() throws Exception {
    ValueMetaNumber commaMeta = new ValueMetaNumber("constant");
    commaMeta.setDecimalSymbol(",");
    commaMeta.setGroupingSymbol(null);
    commaMeta.setConversionMask("#.#");

    Condition.CValue value = numericConstant("0.0", null);
    assertEquals(
        0.0d,
        (Double) value.convertNumericConstant(commaMeta, new ValueMetaString("constant")),
        0.0d);

    value.setText("10.5");
    assertEquals(
        10.5d,
        (Double) value.convertNumericConstant(commaMeta, new ValueMetaString("constant")),
        0.0d);

    value.setText("10,5");
    assertEquals(
        10.5d,
        (Double) value.convertNumericConstant(commaMeta, new ValueMetaString("constant")),
        0.0d);

    value.setText("0,0");
    assertEquals(
        0.0d,
        (Double) value.convertNumericConstant(commaMeta, new ValueMetaString("constant")),
        0.0d);
  }

  @Test
  void localeDecimalNumberConstantStillParses() throws Exception {
    String text = "10" + Const.DEFAULT_DECIMAL_SEPARATOR + "5";
    assertEquals(
        10.5d, (Double) numberGreaterThan(text, null).getRightValue().createValueData(), 0.0d);
  }

  @Test
  void unparseableNumberConstantStillFails() {
    Condition.CValue value = numericConstant("not-a-number", "#.#");
    assertThrows(HopException.class, value::createValueData);

    ValueMetaNumber commaMeta = new ValueMetaNumber("constant");
    commaMeta.setDecimalSymbol(",");
    commaMeta.setGroupingSymbol(null);
    assertThrows(
        HopValueException.class,
        () -> value.convertNumericConstant(commaMeta, new ValueMetaString("constant")));
  }

  private static Condition numberGreaterThan(String text, String mask) {
    Condition condition = new Condition();
    condition.setLeftValueName("amount");
    condition.setFunction(Function.LARGER);
    condition.setRightValue(numericConstant(text, mask));
    return condition;
  }

  private static Condition.CValue numericConstant(String text, String mask) {
    Condition.CValue constant = new Condition.CValue();
    constant.setName("constant");
    constant.setType("Number");
    constant.setText(text);
    constant.setMask(mask);
    constant.setNullValue(false);
    constant.setLength(-1);
    constant.setPrecision(-1);
    return constant;
  }

  private static Condition dateLessThanConstant(String text, String mask) {
    Condition.CValue constant = new Condition.CValue();
    constant.setName("constant");
    constant.setType("Date");
    constant.setText(text);
    constant.setMask(mask);
    constant.setNullValue(false);
    constant.setLength(-1);
    constant.setPrecision(-1);

    Condition condition = new Condition();
    condition.setLeftValueName("date");
    condition.setFunction(Function.SMALLER);
    condition.setRightValue(constant);
    return condition;
  }

  private static void assertDateLessThan(Condition condition) throws Exception {
    SimpleDateFormat iso = isoDate();
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaDate("date"));

    assertTrue(condition.evaluate(rowMeta, new Object[] {iso.parse("2021-12-31")}));
    assertFalse(condition.evaluate(rowMeta, new Object[] {iso.parse("2022-01-01")}));
    assertFalse(condition.evaluate(rowMeta, new Object[] {iso.parse("2022-01-02")}));
  }

  @Test
  void moveConditionUpPreservesOperatorAndEvaluation() throws Exception {
    Condition root = new Condition();
    root.addCondition(idSmallerThan(5L));
    root.addCondition(grpEquals("A"));

    IRowMeta rowMeta = idGrpRowMeta();
    assertIdGrpMatches(root, rowMeta, true, false, false, false);

    root.moveConditionUp(1);

    assertNull(root.getLeftValueName());
    assertFalse(root.isNegated());
    assertEquals(2, root.nrConditions());
    assertEquals(Operator.NONE, root.getCondition(0).getOperator());
    assertEquals("grp", root.getCondition(0).getLeftValueName());
    assertEquals(Operator.AND, root.getCondition(1).getOperator());
    assertEquals("id", root.getCondition(1).getLeftValueName());
    assertIdGrpMatches(root, rowMeta, true, false, false, false);

    Condition reloaded = new Condition(root.getXml());
    assertEquals(Operator.NONE, reloaded.getCondition(0).getOperator());
    assertEquals(Operator.AND, reloaded.getCondition(1).getOperator());
    assertIdGrpMatches(reloaded, rowMeta, true, false, false, false);
  }

  @Test
  void moveConditionDownPreservesNonDefaultOperatorAndEvaluation() throws Exception {
    Condition root = new Condition();
    root.addCondition(idSmallerThan(5L));
    Condition grp = grpEquals("A");
    grp.setOperator(Operator.OR);
    root.addCondition(grp);

    IRowMeta rowMeta = idGrpRowMeta();
    assertIdGrpMatches(root, rowMeta, true, true, true, false);

    root.moveConditionDown(0);

    assertNull(root.getLeftValueName());
    assertFalse(root.isNegated());
    assertEquals(2, root.nrConditions());
    assertEquals(Operator.NONE, root.getCondition(0).getOperator());
    assertEquals("grp", root.getCondition(0).getLeftValueName());
    assertEquals(Operator.OR, root.getCondition(1).getOperator());
    assertEquals("id", root.getCondition(1).getLeftValueName());
    assertIdGrpMatches(root, rowMeta, true, true, true, false);

    Condition reloaded = new Condition(root.getXml());
    assertEquals(Operator.NONE, reloaded.getCondition(0).getOperator());
    assertEquals(Operator.OR, reloaded.getCondition(1).getOperator());
    assertIdGrpMatches(reloaded, rowMeta, true, true, true, false);
  }

  @Test
  void moveConditionWithNegatedTwoChildrenDoesNotMutateParent() throws Exception {
    Condition root = new Condition();
    root.setNegated(true);
    Condition id = idSmallerThan(5L);
    Condition grp = grpEquals("A");
    grp.setOperator(Operator.OR);
    grp.setNegated(true);
    root.addCondition(id);
    root.addCondition(grp);

    IRowMeta rowMeta = idGrpRowMeta();
    // Negated(id < 5 OR NOT grp = A): true iff !(id < 5) && grp == A -> only (9, "A")
    assertIdGrpMatches(root, rowMeta, false, false, true, false);

    root.moveConditionDown(0);

    assertTrue(root.isNegated());
    assertNull(root.getLeftValueName());
    assertEquals(Operator.NONE, root.getCondition(0).getOperator());
    assertTrue(root.getCondition(0).isNegated());
    assertEquals(Operator.OR, root.getCondition(1).getOperator());
    assertFalse(root.getCondition(1).isNegated());
    assertIdGrpMatches(root, rowMeta, false, false, true, false);

    root.moveConditionUp(1);
    assertTrue(root.isNegated());
    assertEquals(Operator.NONE, root.getCondition(0).getOperator());
    assertFalse(root.getCondition(0).isNegated());
    assertEquals(Operator.OR, root.getCondition(1).getOperator());
    assertTrue(root.getCondition(1).isNegated());
    assertIdGrpMatches(root, rowMeta, false, false, true, false);
  }

  @Test
  void moveConditionAcrossMultipleChildrenAndBounds() throws Exception {
    Condition root = new Condition();
    Condition first = idSmallerThan(5L);
    first.setOperator(Operator.AND); // stray non-NONE operator at index 0 should normalize to NONE
    Condition second = grpEquals("A");
    second.setOperator(Operator.OR);
    Condition third = grpEquals("B");
    third.setOperator(Operator.XOR);
    root.addCondition(first);
    root.addCondition(second);
    root.addCondition(third);

    // Boundary no-ops
    root.moveConditionUp(0);
    root.moveConditionDown(2);
    assertEquals("id", root.getCondition(0).getLeftValueName());
    assertEquals("A", root.getCondition(1).getRightValue().getText());
    assertEquals("B", root.getCondition(2).getRightValue().getText());

    // Move middle condition down -> slots stay [NONE, OR, XOR], order becomes [first, third,
    // second]
    root.moveConditionDown(1);
    assertEquals("id", root.getCondition(0).getLeftValueName());
    assertEquals("B", root.getCondition(1).getRightValue().getText());
    assertEquals("A", root.getCondition(2).getRightValue().getText());
    assertEquals(Operator.OR, root.getCondition(1).getOperator());
    assertEquals(Operator.XOR, root.getCondition(2).getOperator());

    // Move first condition down -> stray index-0 operator becomes NONE on incoming child
    root.moveConditionDown(0);
    assertEquals("B", root.getCondition(0).getRightValue().getText());
    assertEquals(Operator.NONE, root.getCondition(0).getOperator());
    assertEquals("id", root.getCondition(1).getLeftValueName());
    assertEquals(Operator.OR, root.getCondition(1).getOperator());
    assertEquals("A", root.getCondition(2).getRightValue().getText());
    assertEquals(Operator.XOR, root.getCondition(2).getOperator());

    // Atomic no-op and out-of-bounds guard
    Condition atomic = idSmallerThan(5L);
    atomic.moveConditionUp(0);
    atomic.moveConditionDown(0);
    assertThrows(IndexOutOfBoundsException.class, () -> root.swapConditions(-1, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> root.swapConditions(0, 3));
  }

  private static IRowMeta idGrpRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("grp"));
    return rowMeta;
  }

  private static Condition idSmallerThan(long value) throws HopException {
    return new Condition(
        "id",
        Function.SMALLER,
        null,
        new ValueMetaAndData(new ValueMetaInteger("constant"), value));
  }

  private static Condition grpEquals(String value) throws HopException {
    return new Condition(
        "grp", Function.EQUAL, null, new ValueMetaAndData(new ValueMetaString("constant"), value));
  }

  private static void assertIdGrpMatches(
      Condition condition,
      IRowMeta rowMeta,
      boolean expected1A,
      boolean expected1B,
      boolean expected9A,
      boolean expected9B) {
    assertEquals(expected1A, condition.evaluate(rowMeta, new Object[] {1L, "A"}));
    assertEquals(expected1B, condition.evaluate(rowMeta, new Object[] {1L, "B"}));
    assertEquals(expected9A, condition.evaluate(rowMeta, new Object[] {9L, "A"}));
    assertEquals(expected9B, condition.evaluate(rowMeta, new Object[] {9L, "B"}));
  }

  private static SimpleDateFormat isoDate() {
    SimpleDateFormat iso = new SimpleDateFormat("yyyy-MM-dd");
    iso.setLenient(false);
    return iso;
  }
}
