/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.mcp.serve;

import java.util.Map;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.core.exception.HopException;

/**
 * {@code propose_metadata_change}: a change of some properties of a metadata object the active
 * project has, kept as a proposal; applying it saves the object as Hop GUI does.
 */
@AgentTool(
    id = McpMetadataChanges.PROPOSE_METADATA_CHANGE,
    name = "Propose a metadata change",
    description = "A change to a metadata object of the active project, as a proposal")
public class McpProposeMetadataChangeTool implements IAgentTool {

  @Override
  public String getDescription() {
    return McpMetadataChanges.PROPOSE_DESCRIPTION;
  }

  @Override
  public String getInputSchema() {
    return McpMetadataChanges.PROPOSE_INPUT;
  }

  @Override
  public AgentToolScope getScope() {
    return AgentToolScope.PROPOSE;
  }

  @Override
  public Object call(Map<String, Object> arguments, IAgentToolContext context) throws HopException {
    return McpMetadataChanges.proposeMetadataChange(arguments, context);
  }

  @Override
  public void apply(AgentToolProposal proposal, IAgentToolContext context) throws HopException {
    McpMetadataChanges.apply(proposal, context);
  }
}
