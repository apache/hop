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
 * The propose tools over HTTP: each caller gets the tools for its own proposals, by the subject of
 * its access token. A token that names neither a subject nor a client can't propose, as its
 * proposals would be those of every such caller.
 */
public final class McpCallerProposeTools implements McpCallerTools {
  private final McpProposeTools proposeTools;
  private final McpJsonMapper jsonMapper;
  private final List<SyncToolSpecification> definitions;

  public McpCallerProposeTools(McpProposeTools proposeTools, McpJsonMapper jsonMapper) {
    this.proposeTools = proposeTools;
    this.jsonMapper = jsonMapper;
    this.definitions = proposeTools.specifications(jsonMapper);
  }

  @Override
  public List<SyncToolSpecification> definitions() {
    return definitions;
  }

  @Override
  public List<SyncToolSpecification> forCaller(McpCaller caller) throws HopException {
    if (!caller.isIdentified()) {
      throw new HopException(
          "Proposals need an access token that names a subject (sub) or a client (client_id,"
              + " azp)");
    }
    return proposeTools.forOwner(caller.subject()).specifications(jsonMapper);
  }
}
