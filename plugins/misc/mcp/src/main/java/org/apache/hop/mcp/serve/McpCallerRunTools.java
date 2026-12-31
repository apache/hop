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

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.List;
import org.apache.hop.core.exception.HopException;

/**
 * The run tools over HTTP: each caller can only stop the executions it started, by the subject of
 * its access token. A token that names neither a subject nor a client can't start any, as they
 * would be those of every such caller.
 */
public final class McpCallerRunTools implements McpCallerTools {
  private final McpRunTools runTools;
  private final McpJsonMapper jsonMapper;

  public McpCallerRunTools(McpRunTools runTools, McpJsonMapper jsonMapper) {
    this.runTools = runTools;
    this.jsonMapper = jsonMapper;
  }

  @Override
  public List<SyncToolSpecification> definitions() {
    return runTools.specifications(jsonMapper);
  }

  @Override
  public List<SyncToolSpecification> forCaller(McpCaller caller) throws HopException {
    if (!caller.isIdentified()) {
      throw new HopException(
          "Executions need an access token that names a subject (sub) or a client (client_id,"
              + " azp)");
    }
    return runTools.forOwner(caller.subject()).specifications(jsonMapper);
  }
}
