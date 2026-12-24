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
package org.apache.hop.pipeline.transforms.languagemodelchat.internals.huggingface;

import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.langchain4j.data.message.ImageContent;
import dev.langchain4j.data.message.PdfFileContent;
import dev.langchain4j.data.message.TextContent;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.exception.UnsupportedFeatureException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class HuggingFaceChatModelTest {

  private static HuggingFaceChatModel model() {
    // Nothing listens here: a refused request must fail before it is sent.
    return HuggingFaceChatModel.builder()
        .modelResource("http://127.0.0.1:1/model")
        .accessToken("token")
        .timeout(Duration.ofSeconds(1))
        .build();
  }

  @Test
  void anImageIsRefusedInsteadOfDropped() {
    UserMessage message =
        UserMessage.from(
            List.of(TextContent.from("Describe this"), ImageContent.from("aGVsbG8=", "image/png")));

    assertThrows(UnsupportedFeatureException.class, () -> model().chat(message));
  }

  @Test
  void aPdfIsRefusedInsteadOfDropped() {
    UserMessage message =
        UserMessage.from(
            List.of(
                TextContent.from("Summarize this"),
                PdfFileContent.from("aGVsbG8=", "application/pdf")));

    assertThrows(UnsupportedFeatureException.class, () -> model().chat(message));
  }
}
