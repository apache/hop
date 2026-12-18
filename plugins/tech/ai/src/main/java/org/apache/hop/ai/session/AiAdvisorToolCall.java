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
package org.apache.hop.ai.session;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/**
 * One MCP tool call the model made while it answered a question, as the conversation shows it. It
 * holds the names and a short summary of the arguments, never the connection or its headers.
 */
@Getter
@Setter
public class AiAdvisorToolCall {

  /** What became of a call. */
  public enum Outcome implements IEnumHasCodeAndDescription {
    /** The tool ran and gave a result. */
    OK,
    /** The tool, or the server, reported an error. */
    FAILED,
    /** The tool may change things and the user did not allow the call. */
    DENIED,
    /** Not run: the question had used all its tool calls. */
    LIMIT,
    /** The model asked for a tool that isn't offered. */
    UNKNOWN;

    @Override
    public String getCode() {
      return name();
    }

    @Override
    public String getDescription() {
      return BaseMessages.getString(AiAdvisorToolCall.class, "AiAdvisorToolCall.Outcome." + name());
    }
  }

  /** The MCP server connection the tool belongs to; empty for an unknown tool. */
  private String connectionName = "";

  private String toolName = "";

  /** The arguments, shortened to one line. */
  private String argumentSummary = "";

  private Outcome outcome = Outcome.OK;

  /** Why the call failed, shortened; empty when it worked. */
  private String message = "";

  public AiAdvisorToolCall() {}

  public AiAdvisorToolCall(
      String connectionName,
      String toolName,
      String argumentSummary,
      Outcome outcome,
      String message) {
    this.connectionName = connectionName;
    this.toolName = toolName;
    this.argumentSummary = argumentSummary;
    this.outcome = outcome;
    this.message = message;
  }
}
