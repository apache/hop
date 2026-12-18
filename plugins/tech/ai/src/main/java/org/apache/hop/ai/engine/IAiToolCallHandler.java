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
package org.apache.hop.ai.engine;

import org.apache.hop.ai.session.AiAdvisorToolCall;

/**
 * What the AI Assistant does around the MCP tool calls of a question: ask the user before a tool
 * that may change things, and show each call. Called from the thread that sends the question.
 */
public interface IAiToolCallHandler {

  /** Denies every tool that may change things and shows nothing. */
  IAiToolCallHandler NONE =
      new IAiToolCallHandler() {
        @Override
        public boolean approve(String connectionName, String toolName, String argumentSummary) {
          return false;
        }

        @Override
        public void called(AiAdvisorToolCall call) {
          // Nothing to show
        }
      };

  /**
   * Whether the user allows a call of a tool that isn't marked read-only. Waits for the answer.
   *
   * @return false to skip the call; the model is told the user did not allow it
   */
  boolean approve(String connectionName, String toolName, String argumentSummary);

  /** A call was made, refused or skipped. */
  void called(AiAdvisorToolCall call);
}
