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

import java.util.Collection;
import java.util.EnumSet;
import java.util.Set;

/**
 * A group of tools that an MCP configuration switches on, and the scope an OAuth access token needs
 * for it over HTTP.
 */
public enum McpScope {
  /** List, read and search what was harvested, and validate the files of the active project. */
  READ("hop.read"),

  /** Propose changes to pipelines and workflows, kept by the server for a person to review. */
  PROPOSE("hop.propose"),

  /** Apply or reject the proposals of the propose scope: applying writes them to the project. */
  APPLY("hop.apply"),

  /** Change the Hop installation: create projects and environments, and install plugins. */
  MANAGE("hop.manage");

  private final String tokenScope;

  McpScope(String tokenScope) {
    this.tokenScope = tokenScope;
  }

  /** The scope an access token carries to use these tools, such as {@code hop.read}. */
  public String tokenScope() {
    return tokenScope;
  }

  /**
   * The scopes the given token scopes grant.
   *
   * @param tokenScopes the scopes of an access token, any others included
   * @return the scopes among them, possibly none
   */
  public static Set<McpScope> granted(Collection<String> tokenScopes) {
    Set<McpScope> granted = EnumSet.noneOf(McpScope.class);
    for (McpScope scope : values()) {
      if (tokenScopes.contains(scope.tokenScope)) {
        granted.add(scope);
      }
    }
    return granted;
  }
}
