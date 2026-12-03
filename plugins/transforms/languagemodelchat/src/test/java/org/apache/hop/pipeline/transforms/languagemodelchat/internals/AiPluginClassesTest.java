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

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hop.core.HopClientEnvironment;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The lookup of AI plugin classes. Whether the hop-ai class loader picks up the AI plugin's jar is
 * shown by integration test {@code ai/0007-model-choice} run on its own.
 */
class AiPluginClassesTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void aClassThatIsThereIsLoadedDirectly() throws Exception {
    assertSame(LanguageModel.class, AiPluginClasses.load(LanguageModel.class.getName()));
  }

  @Test
  void withoutTheAiPluginTheClassIsNotFound() {
    assertThrows(
        ClassNotFoundException.class,
        () -> AiPluginClasses.load("org.apache.hop.ai.engine.NoSuchFactory"));
  }
}
