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

package org.apache.hop.beam.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseTarget;
import org.junit.jupiter.api.Test;

/**
 * Several target streams of a transform can lead to one transform: two Switch / case values with
 * the same target transform, a default target that is also the target of a case. The transform gets
 * one output per target transform (issue #9907).
 */
class BeamSwitchCaseTargetsTest {

  private static SwitchCaseMeta switchCase(String defaultTarget, String... valuesAndTargets) {
    SwitchCaseMeta meta = new SwitchCaseMeta();
    for (int i = 0; i < valuesAndTargets.length; i += 2) {
      SwitchCaseTarget target = new SwitchCaseTarget();
      target.setCaseValue(valuesAndTargets[i]);
      target.setCaseTargetTransformName(valuesAndTargets[i + 1]);
      meta.getCaseTargets().add(target);
    }
    meta.setDefaultTargetTransformName(defaultTarget);
    List<TransformMeta> transforms =
        List.of(
            new TransformMeta("coast", new DummyMeta()),
            new TransformMeta("florida", new DummyMeta()),
            new TransformMeta("rest", new DummyMeta()));
    meta.searchInfoAndTargetTransforms(transforms);
    return meta;
  }

  @Test
  void twoCasesWithTheSameTargetGiveOneOutput() {
    SwitchCaseMeta meta = switchCase("rest", "CA", "coast", "FL", "florida", "NY", "coast");
    assertEquals(
        List.of("coast", "florida", "rest"),
        BeamGenericTransformHandler.targetTransformNames(meta.getTransformIOMeta()));
  }

  @Test
  void aDefaultTargetThatIsAlsoACaseTargetGivesOneOutput() {
    SwitchCaseMeta meta = switchCase("florida", "CA", "coast", "FL", "florida");
    assertEquals(
        List.of("coast", "florida"),
        BeamGenericTransformHandler.targetTransformNames(meta.getTransformIOMeta()));
  }

  @Test
  void aCaseWithoutATargetTransformHasNoOutput() {
    SwitchCaseMeta meta = switchCase("rest", "CA", "coast", "XX", "missing");
    assertEquals(
        List.of("coast", "rest"),
        BeamGenericTransformHandler.targetTransformNames(meta.getTransformIOMeta()));
  }
}
