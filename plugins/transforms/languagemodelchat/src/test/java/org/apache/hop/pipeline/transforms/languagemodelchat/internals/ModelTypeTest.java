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

package org.apache.hop.pipeline.transforms.languagemodelchat.internals;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class ModelTypeTest {

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @Test
  void modelTypeDescriptions_hasEntryPerEnum() {
    assertEquals(ModelType.values().length, ModelType.modelTypeDescriptions().length);
  }

  @Test
  void typeFromDescription_matchesEnumDescription() {
    ModelType openAi = ModelType.OPEN_AI;
    assertEquals(openAi, ModelType.typeFromDescription(openAi.description()));
  }

  @Test
  void typeFromDescription_unknownFallsBackToOpenAi() {
    assertEquals(ModelType.OPEN_AI, ModelType.typeFromDescription("___not_a_real_model_label___"));
  }

  @Test
  void codeAndDescriptionPresent() {
    for (ModelType t : ModelType.values()) {
      assertNotNull(t.code());
      assertNotNull(t.description());
    }
  }

  @Test
  void fromCodeReadsBackEveryCode() {
    for (ModelType type : ModelType.values()) {
      assertEquals(type, ModelType.fromCode(type.code()));
    }
  }

  @Test
  void fromCodeOrDescriptionAcceptsBoth() {
    for (ModelType type : ModelType.values()) {
      assertEquals(type, ModelType.fromCodeOrDescription(type.code()));
      assertEquals(type, ModelType.fromCodeOrDescription(type.description()));
    }
  }

  @Test
  void parseOrNullAcceptsBothAndRejectsUnknown() {
    for (ModelType type : ModelType.values()) {
      assertEquals(type, ModelType.parseOrNull(type.code()));
      assertEquals(type, ModelType.parseOrNull(type.description()));
    }
    assertNull(ModelType.parseOrNull("NO_SUCH_TYPE"));
    assertNull(ModelType.parseOrNull(null));
    assertNull(ModelType.parseOrNull(""));
  }

  @Test
  void unknownAndEmptyFallBackToOpenAi() {
    assertEquals(ModelType.OPEN_AI, ModelType.fromCode("NO_SUCH_TYPE"));
    assertEquals(ModelType.OPEN_AI, ModelType.fromCode(null));
    assertEquals(ModelType.OPEN_AI, ModelType.fromCodeOrDescription("NO_SUCH_TYPE"));
    assertEquals(ModelType.OPEN_AI, ModelType.fromCodeOrDescription(null));
    assertEquals(ModelType.OPEN_AI, ModelType.fromCodeOrDescription(""));
  }

  @Test
  void codesAreStableConstantNames() {
    for (ModelType type : ModelType.values()) {
      assertEquals(type.name(), type.code());
    }
  }
}
