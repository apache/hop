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

package org.apache.hop.pipeline.transforms.filterrows;

import static org.apache.hop.core.Condition.Function.EQUAL;
import static org.apache.hop.core.Condition.Function.REGEXP;
import static org.apache.hop.core.Condition.Function.SMALLER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.Condition;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.InlineRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class FilterRowsTest {

  @BeforeAll
  static void setUp() throws Exception {
    HopEnvironment.init();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("variableValueTypes")
  void resolvesAndConvertsVariableForSupportedScalarTypes(
      String type,
      IValueMeta valueMeta,
      Object matchingValue,
      Object differentValue,
      String variable)
      throws Exception {
    Condition.CValue constant =
        new Condition.CValue(new ValueMetaAndData(valueMeta, matchingValue));
    constant.setText("${FILTER_VALUE}");
    Condition metadataCondition = new Condition();
    metadataCondition.setLeftValueName("value");
    metadataCondition.setFunction(EQUAL);
    metadataCondition.setRightValue(constant);

    FilterRows transform = createTransform(metadataCondition);
    transform.setVariable("FILTER_VALUE", variable);
    Condition runtimeCondition = metadataCondition.clone();
    transform.resolveVariables(runtimeCondition);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(valueMeta.clone());
    assertEquals(variable, runtimeCondition.getRightValueString());
    assertEquals("${FILTER_VALUE}", metadataCondition.getRightValueString());
    assertTrue(runtimeCondition.evaluate(rowMeta, new Object[] {matchingValue}));
    assertFalse(runtimeCondition.evaluate(rowMeta, new Object[] {differentValue}));
  }

  @Test
  void resolvesVariablesInNestedConditionValuesWithoutChangingMetadata() throws Exception {
    Condition stringCondition =
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "${NAME}"));
    Condition regexCondition =
        new Condition("code", REGEXP, null, new ValueMetaAndData("constant", "${CODE_REGEX}"));
    Condition condition = new Condition();
    condition.addCondition(stringCondition);
    condition.addCondition(regexCondition);

    FilterRows transform = createTransform(condition);
    transform.setVariable("NAME", "Alice");
    transform.setVariable("CODE_REGEX", "A-[0-9]+");

    Condition runtimeCondition = condition.clone();
    transform.resolveVariables(runtimeCondition);

    assertEquals("Alice", runtimeCondition.getCondition(0).getRightValueString());
    assertEquals("A-[0-9]+", runtimeCondition.getCondition(1).getRightValueString());
    assertEquals("${NAME}", condition.getCondition(0).getRightValueString());
    assertEquals("${CODE_REGEX}", condition.getCondition(1).getRightValueString());

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaString("code"));
    assertTrue(runtimeCondition.evaluate(rowMeta, new Object[] {"Alice", "A-123"}));
    assertFalse(runtimeCondition.evaluate(rowMeta, new Object[] {"Alice", "B-123"}));
  }

  /**
   * Regression for #7734: after init(), the engine must keep evaluating a private clone of the
   * condition. Mutating shared transform metadata (as the GUI does when OK is pressed on a running
   * pipeline) must not change routing for the active execution.
   */
  @Test
  void runtimeConditionIsIsolatedFromMetadataMutationAfterInit() throws Exception {
    Condition metadataCondition =
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "Alice"));
    FilterRows transform = createTransform(metadataCondition);
    FilterRowsMeta meta = transform.getMeta();

    assertTrue(transform.init());
    Condition runtimeCondition = transform.getData().condition;
    assertNotNull(runtimeCondition);
    assertNotSame(meta.getCondition(), runtimeCondition);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    Object[] aliceRow = {"Alice"};
    Object[] bobRow = {"Bob"};

    assertTrue(runtimeCondition.evaluate(rowMeta, aliceRow));
    assertFalse(runtimeCondition.evaluate(rowMeta, bobRow));

    // Simulate a GUI edit while the pipeline is still running: replace the meta condition.
    Condition editedCondition =
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "Bob"));
    meta.setCondition(editedCondition);

    assertNotSame(meta.getCondition(), runtimeCondition);
    assertTrue(
        runtimeCondition.evaluate(rowMeta, aliceRow),
        "Runtime condition must keep the rule captured at init()");
    assertFalse(runtimeCondition.evaluate(rowMeta, bobRow));
    assertFalse(
        meta.getCondition().evaluate(rowMeta, aliceRow),
        "Metadata condition really changed to the edited rule");
    assertTrue(meta.getCondition().evaluate(rowMeta, bobRow));
  }

  /**
   * Same isolation guarantee for nested conditions: editing a child on the meta condition after
   * init must not affect the runtime clone.
   */
  @Test
  void nestedRuntimeConditionIsIsolatedFromMetadataMutationAfterInit() throws Exception {
    Condition nameCondition =
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "Alice"));
    Condition codeCondition =
        new Condition("code", EQUAL, null, new ValueMetaAndData("constant", "A-1"));
    Condition metadataCondition = new Condition();
    metadataCondition.addCondition(nameCondition);
    metadataCondition.addCondition(codeCondition);

    FilterRows transform = createTransform(metadataCondition);
    FilterRowsMeta meta = transform.getMeta();

    assertTrue(transform.init());
    Condition runtimeCondition = transform.getData().condition;
    assertNotNull(runtimeCondition);
    assertNotSame(meta.getCondition(), runtimeCondition);
    assertNotSame(meta.getCondition().getCondition(0), runtimeCondition.getCondition(0));

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaString("code"));
    Object[] matchingRow = {"Alice", "A-1"};

    assertTrue(runtimeCondition.evaluate(rowMeta, matchingRow));

    // Mutate nested meta condition in place (also possible via shared Condition graphs).
    meta.getCondition().getCondition(0).getRightValue().setText("Bob");
    meta.getCondition().getCondition(0).clearFieldPositions();

    assertTrue(
        runtimeCondition.evaluate(rowMeta, matchingRow),
        "Nested runtime condition must not observe meta mutations after init()");
    assertEquals("Alice", runtimeCondition.getCondition(0).getRightValueString());
    assertEquals("Bob", meta.getCondition().getCondition(0).getRightValueString());
    assertFalse(meta.getCondition().evaluate(rowMeta, matchingRow));
  }

  /**
   * Regression for #3051: a Date constant whose stored text is Hop's compatible format while the
   * mask is the user format must still evaluate after init() clones and caches the condition.
   */
  @Test
  void dateConstantWithLegacyCompatibleTextEvaluatesAfterInit() throws Exception {
    Condition.CValue constant = new Condition.CValue();
    constant.setName("constant");
    constant.setType("Date");
    constant.setText("2022/01/01 00:00:00.000");
    constant.setMask("yyyy-MM-dd");
    constant.setNullValue(false);
    constant.setLength(-1);
    constant.setPrecision(-1);

    Condition metadataCondition = new Condition();
    metadataCondition.setLeftValueName("value");
    metadataCondition.setFunction(SMALLER);
    metadataCondition.setRightValue(constant);

    FilterRows transform = createTransform(metadataCondition);
    assertTrue(transform.init());
    Condition runtimeCondition = transform.getData().condition;

    SimpleDateFormat iso = new SimpleDateFormat("yyyy-MM-dd");
    iso.setLenient(false);
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaDate("value"));

    assertTrue(runtimeCondition.evaluate(rowMeta, new Object[] {iso.parse("2021-12-31")}));
    assertFalse(runtimeCondition.evaluate(rowMeta, new Object[] {iso.parse("2022-01-01")}));
    assertFalse(runtimeCondition.evaluate(rowMeta, new Object[] {iso.parse("2022-01-02")}));
  }

  @Test
  void descendingFieldIsComparedAscendingWithoutChangingTheSharedInputMeta() throws Exception {
    Condition.CValue ten = new Condition.CValue();
    ten.setName("constant");
    ten.setType("Integer");
    ten.setText("10");
    ten.setNullValue(false);
    ten.setLength(-1);
    ten.setPrecision(-1);

    Condition condition = new Condition();
    condition.setLeftValueName("value");
    condition.setFunction(SMALLER);
    condition.setRightValueName("");
    condition.setRightValue(ten);

    final var transform = spy(createTransform(condition));
    assertTrue(transform.init());

    final var schema = new RowMeta();
    final var value = new ValueMetaInteger("value");
    value.setSortedDescending(true);
    schema.addValueMeta(value);
    final var conditionRowMeta = spy(schema.clone());
    final var inputRowMeta = spy(schema);
    doReturn(schema.clone(), conditionRowMeta).when(inputRowMeta).clone();
    transform.setInputRowMeta(inputRowMeta);

    final Object[] accepted = {5L};
    final Object[] rejected = {15L};
    doReturn(accepted, rejected, (Object) null).when(transform).getRow();
    doNothing().when(transform).putRow(any(IRowMeta.class), any(Object[].class));

    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    // Only 5 < 10 is kept: the descending sort order did not invert the comparison.
    verify(transform).putRow(any(IRowMeta.class), same(accepted));
    verify(transform).putRow(any(IRowMeta.class), any(Object[].class));
    // One lookup to normalize sort order and one to prepare the condition; none during evaluation.
    verify(conditionRowMeta, times(2)).indexOfValue("value");
    assertTrue(inputRowMeta.getValueMeta(0).isSortedDescending());
  }

  private static Stream<Arguments> variableValueTypes() throws Exception {
    ValueMetaDate dateMeta = new ValueMetaDate("value");
    dateMeta.setConversionMask("yyyy-MM-dd");
    Date date = new SimpleDateFormat("yyyy-MM-dd").parse("2026-07-29");
    Date otherDate = new SimpleDateFormat("yyyy-MM-dd").parse("2026-07-30");

    ValueMetaTimestamp timestampMeta = new ValueMetaTimestamp("value");
    timestampMeta.setConversionMask("yyyy-MM-dd HH:mm:ss.SSS");
    Timestamp timestamp = Timestamp.valueOf("2026-07-29 12:34:56.789");
    Timestamp otherTimestamp = Timestamp.valueOf("2026-07-29 12:34:57.789");

    return Stream.of(
        Arguments.of("String", new ValueMetaString("value"), "Alice", "Bob", "Alice"),
        Arguments.of("Integer", new ValueMetaInteger("value"), 42L, 43L, "42"),
        Arguments.of("Number", new ValueMetaNumber("value"), 12.5D, 13.5D, "12.5"),
        Arguments.of(
            "BigNumber",
            new ValueMetaBigNumber("value"),
            new BigDecimal("123456789.0123"),
            new BigDecimal("123456789.0124"),
            "123456789.0123"),
        Arguments.of("Boolean", new ValueMetaBoolean("value"), true, false, "Y"),
        Arguments.of("Date", dateMeta, date, otherDate, "2026-07-29"),
        Arguments.of(
            "Timestamp", timestampMeta, timestamp, otherTimestamp, "2026-07-29 12:34:56.789"));
  }

  private static FilterRows createTransform(Condition condition) {
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(condition);
    TransformMeta transformMeta = new TransformMeta("Filter rows", meta);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(transformMeta);
    return new FilterRows(
        transformMeta, meta, new FilterRowsData(), 0, pipelineMeta, new LocalPipelineEngine());
  }

  /** Rows to a transform that was deleted would silently be lost (#10004). */
  @Test
  void targetThatIsNotInThePipelineFailsInit() throws Exception {
    assertFalse(filterTo("deleted transform", "rejected", true).init());
    assertFalse(filterTo("accepted", "deleted transform", true).init());
  }

  @Test
  void existingUnsetAndDisabledTargetsInit() throws Exception {
    assertTrue(filterTo("accepted", "rejected", true).init());
    assertTrue(filterTo("accepted", null, true).init());
    assertTrue(filterTo("", "rejected", true).init());
    assertTrue(filterTo(null, null, true).init());
    assertTrue(filterTo("accepted", "rejected", false).init());
  }

  @ParameterizedTest
  @MethodSource("singleRouteConfigurations")
  void inlineEligibleFilterPreservesSingleRouteAndDrops(
      String trueTarget, String falseTarget, boolean sendTrue, boolean sendFalse) throws Exception {
    final var transform = spy(filterTo(trueTarget, falseTarget, true));
    // Only the accepted hop is physical; an explicit route to the disabled hop drops rows.
    transform.getPipelineMeta().getPipelineHop(1).setEnabled(false);
    final var accepted = mock(IRowSet.class);
    doReturn(accepted).when(transform).findOutputRowSet("filter", 0, "accepted", 0);
    doNothing().when(transform).putRowTo(any(IRowMeta.class), any(Object[].class), any());
    doNothing().when(transform).putRow(any(IRowMeta.class), any(Object[].class));
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    transform.setInputRowMeta(rowMeta);
    final Object[] alice = {"Alice"};
    final Object[] bob = {"Bob"};
    doReturn(alice, bob, (Object) null).when(transform).getRow();

    assertTrue(transform.getMeta().supportsInlineChaining());
    assertTrue(transform.init());
    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    assertFalse(transform.processRow());
    verify(transform, times(3)).getRow();

    if (trueTarget == null && falseTarget == null) {
      verify(transform).putRow(any(IRowMeta.class), same(alice));
      verify(transform, times(0)).putRow(any(IRowMeta.class), same(bob));
      verify(transform, times(0)).putRowTo(any(IRowMeta.class), any(Object[].class), any());
    } else {
      verify(transform, times(0)).putRow(any(IRowMeta.class), any(Object[].class));
      verify(transform, times(sendTrue ? 1 : 0))
          .putRowTo(any(IRowMeta.class), same(alice), same(accepted));
      verify(transform, times(sendFalse ? 1 : 0))
          .putRowTo(any(IRowMeta.class), same(bob), same(accepted));
      verify(transform, times((sendTrue ? 1 : 0) + (sendFalse ? 1 : 0)))
          .putRowTo(any(IRowMeta.class), any(Object[].class), any());
    }
  }

  @ParameterizedTest
  @MethodSource("targetedHandoffModes")
  @Timeout(30)
  void targetedFilterRoutesRowsAcrossInlineAndBufferedHops(
      boolean inline, boolean lockFree, Class<? extends IRowSet> acceptedHandoff) throws Exception {
    final var pipelineMeta = filterTo("accepted", "rejected", true).getPipelineMeta();
    final var source = new TransformMeta("source", new DummyMeta());
    final var sink = new TransformMeta("accepted sink", new DummyMeta());
    pipelineMeta.addTransform(source);
    pipelineMeta.addTransform(sink);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, pipelineMeta.findTransform("filter")));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(pipelineMeta.findTransform("accepted"), sink));

    final var pipeline = new LocalPipelineEngine(pipelineMeta);
    final var config =
        (LocalPipelineRunConfiguration)
            pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
    config.setEnableInlineChaining(inline);
    config.setLockFreeRowSets(lockFree);
    config.setRowSetSize("4");
    pipeline.prepareExecution();
    final List<String> accepted = new ArrayList<>();
    final List<String> rejected = new ArrayList<>();
    collectRows(pipeline, "accepted sink", accepted);
    collectRows(pipeline, "rejected", rejected);

    final var producer = pipeline.addRowProducer("source", 0);
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    try {
      for (final var name : List.of("Bob", "Alice", "Carol", "Alice")) {
        assertTrue(producer.putRow(rowMeta, new Object[] {name}, false));
      }
      producer.finished();
      pipeline.startThreads();
      pipeline.waitUntilFinished();
    } finally {
      if (!pipeline.isFinished()) {
        pipeline.stopAll();
      }
    }

    assertEquals(0, pipeline.getErrors());
    assertInstanceOf(acceptedHandoff, pipeline.findRowSet("filter", 0, "accepted", 0));
    final Class<? extends IRowSet> bufferedHandoff =
        lockFree ? LockFreeRowSet.class : BlockingRowSet.class;
    assertInstanceOf(bufferedHandoff, pipeline.findRowSet("filter", 0, "rejected", 0));
    assertEquals(List.of("Alice", "Alice"), accepted);
    assertEquals(List.of("Bob", "Carol"), rejected);
    assertEquals(4, pipeline.getTransform("filter", 0).getLinesRead());
    assertEquals(4, pipeline.getTransform("filter", 0).getLinesWritten());
  }

  private static void collectRows(
      LocalPipelineEngine pipeline, String transform, List<String> rows) {
    pipeline
        .getTransform(transform, 0)
        .addRowListener(
            new RowAdapter() {
              @Override
              public void rowWrittenEvent(IRowMeta rowMeta, Object[] row) {
                rows.add((String) row[0]);
              }
            });
  }

  private static Stream<Arguments> targetedHandoffModes() {
    return Stream.of(
        Arguments.of(false, false, BlockingRowSet.class),
        Arguments.of(false, true, LockFreeRowSet.class),
        Arguments.of(true, false, InlineRowSet.class),
        // AUTO preserves parallelism on lock-free edges.
        Arguments.of(true, true, LockFreeRowSet.class));
  }

  private static Stream<Arguments> singleRouteConfigurations() {
    return Stream.of(
        Arguments.of(null, null, true, false),
        Arguments.of("accepted", null, true, false),
        Arguments.of(null, "accepted", false, true),
        Arguments.of("accepted", "accepted", true, true),
        Arguments.of("accepted", "rejected", true, false),
        Arguments.of("rejected", "accepted", false, true),
        Arguments.of("rejected", null, false, false));
  }

  private static FilterRows filterTo(String trueTarget, String falseTarget, boolean hopsEnabled)
      throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "Alice")));
    meta.setTrueTransformName(trueTarget);
    meta.setFalseTransformName(falseTarget);
    TransformMeta filter = new TransformMeta("filter", meta);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(filter);
    for (String name : new String[] {"accepted", "rejected"}) {
      TransformMeta target = new TransformMeta(name, new DummyMeta());
      pipelineMeta.addTransform(target);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, target, hopsEnabled));
    }
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    LocalPipelineEngine pipeline = new LocalPipelineEngine();
    pipeline.rowsets = new ArrayList<>();
    return new FilterRows(filter, meta, new FilterRowsData(), 0, pipelineMeta, pipeline);
  }
}
