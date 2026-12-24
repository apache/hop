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

package org.apache.hop.mcp.serve;

import java.util.Map;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.core.exception.HopException;

/**
 * {@code get_metadata_schema}: the metadata types of the Hop installation, or the schema of one.
 */
@AgentTool(
    id = McpMetadataTools.GET_METADATA_SCHEMA,
    name = "Metadata schema",
    description = "The metadata types, or the JSON schema of one")
public class McpGetMetadataSchemaTool implements IAgentTool {

  @Override
  public String getDescription() {
    return McpMetadataTools.SCHEMA_DESCRIPTION;
  }

  @Override
  public String getInputSchema() {
    return McpMetadataTools.SCHEMA_INPUT;
  }

  @Override
  public AgentToolScope getScope() {
    return AgentToolScope.READ;
  }

  /** The types of the Hop installation are described without a project too. */
  @Override
  public boolean needsProject() {
    return false;
  }

  /** A schema is Hop's own text. */
  @Override
  public boolean returnsProjectData() {
    return false;
  }

  @Override
  public Object call(Map<String, Object> arguments, IAgentToolContext context) throws HopException {
    return McpMetadataTools.getMetadataSchema(arguments, context.getMetadataProvider());
  }
}
