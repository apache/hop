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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.langchain4j.exception.HttpException;
import org.junit.jupiter.api.Test;

class SamplingFallbackChatModelTest {

  @Test
  void recognisesWhatProvidersSendForARejectedSamplingParameter() {
    // Anthropic, claude-opus-4-7
    assertTrue(
        SamplingFallbackChatModel.isSamplingRejected(
            new HttpException(
                400,
                "{\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\","
                    + "\"message\":\"`temperature` is deprecated for this model.\"}}")));
    // OpenAI reasoning models
    assertTrue(
        SamplingFallbackChatModel.isSamplingRejected(
            new RuntimeException(
                "Unsupported parameter: 'temperature' is not supported with this model.")));
    assertTrue(
        SamplingFallbackChatModel.isSamplingRejected(
            new RuntimeException(
                "Unsupported value: 'temperature' does not support 0.3 with this model. Only the"
                    + " default (1) value is supported.")));
    assertTrue(
        SamplingFallbackChatModel.isSamplingRejected(
            new IllegalStateException("failed", new RuntimeException("`top_k` is not supported"))));
  }

  @Test
  void otherErrorsKeepTheParameters() {
    // A value out of range is the user's to fix, not a reason to drop the parameter.
    assertFalse(
        SamplingFallbackChatModel.isSamplingRejected(
            new RuntimeException("temperature: range: 0..1")));
    assertFalse(
        SamplingFallbackChatModel.isSamplingRejected(new RuntimeException("Connection refused")));
    assertFalse(SamplingFallbackChatModel.isSamplingRejected(null));
  }
}
