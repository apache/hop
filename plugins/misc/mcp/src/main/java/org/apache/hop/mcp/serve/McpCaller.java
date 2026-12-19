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

import java.util.Set;

/**
 * Who sends a request over HTTP, as their access token says.
 *
 * @param subject the subject of the token, or the client it was issued to when it has none
 * @param scopes what the token allows, among the scopes the server offers
 */
public record McpCaller(String subject, Set<McpScope> scopes) {
  /** The subject of a token that names neither a subject nor a client. */
  public static final String UNKNOWN_SUBJECT = "unknown";

  public McpCaller {
    scopes = Set.copyOf(scopes);
  }

  /** False when the token names neither a subject nor a client, so callers can't be told apart. */
  public boolean isIdentified() {
    return !UNKNOWN_SUBJECT.equals(subject);
  }
}
