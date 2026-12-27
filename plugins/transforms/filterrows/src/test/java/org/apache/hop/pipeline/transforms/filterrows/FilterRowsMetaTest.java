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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Condition;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.PipelineBufferDeadlockAnalyzer;
import org.apache.hop.pipeline.analysis.StaticRow;
import org.apache.hop.pipeline.transform.InlineChainingCost;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformSerializationTestUtil;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.loadsave.validator.ConditionLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.IFieldLoadSaveValidator;
import org.apache.hop.pipeline.transforms.loadsave.validator.StringLoadSaveValidator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FilterRowsMetaTest {
  @Test
  void inlineChainingCostIsLightForSixSimpleCriteriaAndModerateForSeven() {
    final var meta = new FilterRowsMeta();
    final var condition = new Condition();
    meta.setCondition(condition);
    for (int i = 0; i < 6; i++) {
      condition.addCondition(simpleCriterion());
    }
    assertEquals(InlineChainingCost.LIGHT, meta.estimateInlineChainingCost(null));

    condition.addCondition(simpleCriterion());
    assertEquals(InlineChainingCost.MODERATE, meta.estimateInlineChainingCost(null));
  }

  @Test
  void inlineChainingCostIsHeavyForDeeplyNestedCriteria() {
    final var meta = new FilterRowsMeta();
    var condition = simpleCriterion();
    for (int i = 0; i < 4; i++) {
      final var parent = new Condition();
      parent.addCondition(simpleCriterion());
      parent.addCondition(condition);
      condition = parent;
    }
    meta.setCondition(condition);
    assertEquals(InlineChainingCost.HEAVY, meta.estimateInlineChainingCost(null));
  }

  @Test
  void inlineChainingCostAccountsForPerRowRegexCompilationAndDynamicPatterns() {
    final var meta = new FilterRowsMeta();
    final var condition = simpleCriterion();
    condition.setFunction(Condition.Function.REGEXP);
    condition.setRightValueName(null);
    final var value = new Condition.CValue();
    value.setText("${FILTER_PATTERN}");
    condition.setRightValue(value);
    meta.setCondition(condition);
    final var variables = new Variables();
    variables.setVariable("FILTER_PATTERN", "a.b");
    assertEquals(InlineChainingCost.MODERATE, meta.estimateInlineChainingCost(variables));

    variables.setVariable("FILTER_PATTERN", "((a+)+)+$");
    assertEquals(InlineChainingCost.HEAVY, meta.estimateInlineChainingCost(variables));
    assertEquals("${FILTER_PATTERN}", value.getText());

    variables.setVariable("FILTER_PATTERN", "a.b");
    condition.setRightValueName("patternField");
    assertEquals(InlineChainingCost.HEAVY, meta.estimateInlineChainingCost(variables));
  }

  private static Condition simpleCriterion() {
    final var condition = new Condition();
    condition.setLeftValueName("left");
    condition.setFunction(EQUAL);
    condition.setRightValueName("right");
    return condition;
  }

  @Test
  void staticRoutingUsesTypedConditionsAndBothConfiguredTargets() throws Exception {
    RowMeta schema = new RowMeta();
    schema.addValueMeta(new ValueMetaInteger("route"));
    StaticRow row = new StaticRow(schema);
    row.setConstant(0, 7L);
    TransformMeta source =
        new TransformMeta(
            "Source",
            new DummyMeta() {
              @Override
              public StaticRow bufferOutputRow(List<StaticRow> inputs, String name) {
                return row;
              }
            });
    FilterRowsMeta filterMeta = new FilterRowsMeta();
    Condition condition =
        new Condition(
            "route",
            Condition.Function.EQUAL,
            null,
            new ValueMetaAndData(new ValueMetaInteger("expected"), 7L));
    filterMeta.setCondition(condition);
    filterMeta.setTrueTransformName("Left");
    filterMeta.setFalseTransformName("Right");
    TransformMeta filter = new TransformMeta("Filter", filterMeta);
    TransformMeta left = new TransformMeta("Left", new DummyMeta());
    TransformMeta right = new TransformMeta("Right", new DummyMeta());
    TransformMeta sink = new TransformMeta("Sink", new DummyMeta());
    PipelineMeta pipeline = new PipelineMeta();
    List.of(source, filter, left, right, sink).forEach(pipeline::addTransform);
    Set.of(
            new PipelineHopMeta(source, filter),
            new PipelineHopMeta(filter, left),
            new PipelineHopMeta(filter, right),
            new PipelineHopMeta(left, sink),
            new PipelineHopMeta(right, sink))
        .forEach(pipeline::addPipelineHop);

    assertEquals(0, PipelineBufferDeadlockAnalyzer.observationHops(pipeline).size());
    condition.getRightValue().setText("${ROUTE}");
    assertEquals(2, PipelineBufferDeadlockAnalyzer.observationHops(pipeline).size());
  }

  @BeforeEach
  void setUpLoadSave() throws Exception {
    HopEnvironment.init();
    PluginRegistry.init();
    List<String> attributes = Arrays.asList("condition", "send_true_to", "send_false_to");

    Map<String, String> getterMap = new HashMap<>();
    Map<String, String> setterMap = new HashMap<>();

    Map<String, IFieldLoadSaveValidator<?>> attrValidatorMap = new HashMap<>();
    attrValidatorMap.put("condition", new ConditionLoadSaveValidator());
    attrValidatorMap.put("trueTransformName", new StringLoadSaveValidator());
    attrValidatorMap.put("falseTransformName", new StringLoadSaveValidator());

    getterMap.put("send_true_to", "getTrueTransformName");
    setterMap.put("send_true_to", "setTrueTransformName");
    getterMap.put("send_false_to", "getFalseTransformName");
    setterMap.put("send_false_to", "setFalseTransformName");

    Map<String, IFieldLoadSaveValidator<?>> typeValidatorMap = new HashMap<>();
  }

  @Test
  void testSerialization() throws Exception {

    FilterRowsMeta meta =
        TransformSerializationTestUtil.testSerialization(
            "/filter-rows-transform-basic.xml", FilterRowsMeta.class);
    assertEquals("True", meta.getTransformIOMeta().getTargetStreams().get(0).getSubject());
    assertEquals("False", meta.getTransformIOMeta().getTargetStreams().get(1).getSubject());

    Condition condition = meta.getCondition();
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
  void testClone() {
    FilterRowsMeta filterRowsMeta = new FilterRowsMeta();
    filterRowsMeta.setCondition(new Condition());
    filterRowsMeta.setTrueTransformName("true");
    filterRowsMeta.setFalseTransformName("false");

    FilterRowsMeta clone = (FilterRowsMeta) filterRowsMeta.clone();
    assertNotNull(clone.getCondition());
    assertEquals("true", clone.getTrueTransformName());
    assertEquals("false", clone.getFalseTransformName());
  }

  /**
   * FilterRowsMeta.clone() must deep-copy the condition tree so copy/paste and undo do not share
   * mutable Condition / CValue instances with the original meta.
   */
  @Test
  void testCloneDeepCopiesCondition() throws Exception {
    Condition nameCondition =
        new Condition("name", EQUAL, null, new ValueMetaAndData("constant", "Alice"));
    Condition codeCondition =
        new Condition("code", EQUAL, null, new ValueMetaAndData("constant", "A-1"));
    Condition condition = new Condition();
    condition.addCondition(nameCondition);
    condition.addCondition(codeCondition);

    FilterRowsMeta filterRowsMeta = new FilterRowsMeta();
    filterRowsMeta.setCondition(condition);
    filterRowsMeta.setTrueTransformName("true");
    filterRowsMeta.setFalseTransformName("false");

    FilterRowsMeta clone = filterRowsMeta.clone();
    assertNotSame(filterRowsMeta, clone);
    assertNotSame(filterRowsMeta.getCondition(), clone.getCondition());
    assertNotSame(
        filterRowsMeta.getCondition().getCondition(0), clone.getCondition().getCondition(0));
    assertNotSame(
        filterRowsMeta.getCondition().getCondition(0).getRightValue(),
        clone.getCondition().getCondition(0).getRightValue());
    assertEquals("true", clone.getTrueTransformName());
    assertEquals("false", clone.getFalseTransformName());
    assertEquals(2, clone.getCondition().nrConditions());
    assertEquals("Alice", clone.getCondition().getCondition(0).getRightValueString());
    assertEquals("A-1", clone.getCondition().getCondition(1).getRightValueString());

    clone.getCondition().getCondition(0).getRightValue().setText("Bob");
    clone.getCondition().getCondition(0).setLeftValueName("other");

    assertEquals("Alice", filterRowsMeta.getCondition().getCondition(0).getRightValueString());
    assertEquals("name", filterRowsMeta.getCondition().getCondition(0).getLeftValueName());
    assertEquals("Bob", clone.getCondition().getCondition(0).getRightValueString());
    assertEquals("other", clone.getCondition().getCondition(0).getLeftValueName());
  }

  @Test
  void modifiedTarget() {
    FilterRowsMeta filterRowsMeta = new FilterRowsMeta();
    TransformMeta trueOutput = new TransformMeta("true", new DummyMeta());
    TransformMeta falseOutput = new TransformMeta("false", new DummyMeta());

    filterRowsMeta.setCondition(new Condition());
    filterRowsMeta.setTrueTransformName(trueOutput.getName());
    filterRowsMeta.setFalseTransformName(falseOutput.getName());
    filterRowsMeta.searchInfoAndTargetTransforms(ImmutableList.of(trueOutput, falseOutput));

    trueOutput.setName("true renamed");
    falseOutput.setName("false renamed");

    assertEquals("true renamed", filterRowsMeta.getTrueTransformName());
    assertEquals("false renamed", filterRowsMeta.getFalseTransformName());
  }

  @Test
  void deletedTarget_isRemovedFromTheMetadata() throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    PipelineMeta pipelineMeta = pipeline(meta);

    assertTrue(delete(pipelineMeta, "accepted"));

    assertTrue(Utils.isEmpty(meta.getTrueTransformName()));
    assertEquals("rejected", meta.getFalseTransformName());
    assertFalse(meta.getXml().contains("accepted"));
    assertTrue(meta.getXml().contains("<send_false_to>rejected</send_false_to>"));
  }

  @Test
  void deletedTarget_keepsARenamedOtherTarget() throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    PipelineMeta pipelineMeta = pipeline(meta);
    pipelineMeta.findTransform("rejected").setName("renamed");

    assertTrue(delete(pipelineMeta, "accepted"));

    assertTrue(Utils.isEmpty(meta.getTrueTransformName()));
    assertEquals("renamed", meta.getFalseTransformName());
    assertEquals(
        pipelineMeta.findTransform("renamed"),
        meta.getTransformIOMeta().getTargetStreams().get(1).getTransformMeta());
  }

  @Test
  void deletedTransformThatIsNoTarget_changesNothing() throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    PipelineMeta pipelineMeta = pipeline(meta);

    assertFalse(meta.cleanAfterHopFromRemove(new TransformMeta("other", new DummyMeta())));
    assertFalse(meta.cleanAfterHopFromRemove(null));
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());

    assertEquals("accepted", meta.getTrueTransformName());
    assertEquals("rejected", meta.getFalseTransformName());
  }

  @Test
  void missingTarget_keepsItsNameAndIsReportedByCheck() throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    PipelineMeta pipelineMeta = pipeline(meta);
    meta.setTrueTransformName("deleted transform");
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());

    assertTrue(meta.getXml().contains("<send_true_to>deleted transform</send_true_to>"));
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        pipelineMeta.findTransform("filter"),
        new RowMeta(),
        new String[] {"input"},
        new String[] {"accepted", "rejected"},
        null,
        new Variables(),
        new MemoryMetadataProvider());
    assertTrue(
        remarks.stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && r.getText().contains("deleted transform")));
  }

  /** filter -> accepted, rejected */
  private static PipelineMeta pipeline(FilterRowsMeta meta) {
    TransformMeta filter = new TransformMeta("filter", meta);
    TransformMeta accepted = new TransformMeta("accepted", new DummyMeta());
    TransformMeta rejected = new TransformMeta("rejected", new DummyMeta());
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta transformMeta : List.of(filter, accepted, rejected)) {
      pipelineMeta.addTransform(transformMeta);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, accepted));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, rejected));
    meta.setTrueTransformName("accepted");
    meta.setFalseTransformName("rejected");
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    return pipelineMeta;
  }

  /** Deletes a target in the order Hop GUI does: the targets are looked up before it is gone. */
  private static boolean delete(PipelineMeta pipelineMeta, String name) {
    TransformMeta filter = pipelineMeta.findTransform("filter");
    TransformMeta target = pipelineMeta.findTransform(name);
    boolean changed = filter.getTransform().cleanAfterHopFromRemove(target);
    filter.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    pipelineMeta.removePipelineHop(
        pipelineMeta.indexOfPipelineHop(pipelineMeta.findPipelineHop(filter, target)));
    pipelineMeta.removeTransform(pipelineMeta.indexOfTransform(target));
    return changed;
  }
}
