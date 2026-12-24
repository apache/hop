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

package org.apache.hop.agent;

import java.util.Map;
import org.apache.hop.core.exception.HopException;

/**
 * A tool an agent can call, such as the MCP server of {@code hop mcp serve}. Annotate the class
 * with {@link org.apache.hop.agent.plugin.AgentTool}: its id is the name of the tool.
 *
 * <p>The host decides which tools a caller gets, by scope, and runs every result through its
 * redaction before the agent sees it. A tool changes nothing in the project: a tool of the {@link
 * AgentToolScope#PROPOSE} scope hands its change to {@link
 * IAgentToolContext#propose(AgentToolChange)}, and it is written only when the caller applies the
 * proposal.
 *
 * <p>The host makes one instance per server and calls it one call at a time.
 */
public interface IAgentTool {

  /** What the tool does, for the agent: when to call it, what it takes and what it returns. */
  String getDescription();

  /**
   * The JSON Schema of the arguments, as text: an object, such as {@code {"type": "object",
   * "properties": {"path": {"type": "string"}}, "required": ["path"]}}.
   */
  String getInputSchema();

  /** What the tool may do. */
  AgentToolScope getScope();

  /** Whether the tool is offered only when a project is active. True by default. */
  default boolean needsProject() {
    return true;
  }

  /**
   * Whether the result holds text from the project, such as a description, a name or a message
   * about a file. The host marks such a result as data, so that an agent doesn't take text in it as
   * instructions. False only for a result that is Hop's own text, such as a schema. True by
   * default.
   */
  default boolean returnsProjectData() {
    return true;
  }

  /**
   * Call the tool.
   *
   * @param arguments the arguments, as the input schema describes them; an object is a map, an
   *     array a list
   * @param context the project, the caller and what else the tool may use
   * @return what the host serializes as JSON for the agent: a map, a list, a text, a number or a
   *     boolean, or nested maps and lists of those
   * @throws HopException when the call fails; the agent gets the message as a tool error
   * @throws IllegalArgumentException when the arguments are wrong; the agent gets the message as a
   *     tool error
   */
  Object call(Map<String, Object> arguments, IAgentToolContext context) throws HopException;

  /**
   * Write a proposal this tool made, when the caller applies it. Only for a tool of the {@link
   * AgentToolScope#PROPOSE} scope. Refuse with an {@link IllegalArgumentException} that says why
   * when the proposal can't be applied as it was made, for example because the file changed since.
   *
   * @param proposal the proposal, as this tool made it
   * @param context the project and the caller who applies it
   * @throws HopException when writing fails
   */
  default void apply(AgentToolProposal proposal, IAgentToolContext context) throws HopException {
    throw new HopException("This tool doesn't apply proposals");
  }
}
