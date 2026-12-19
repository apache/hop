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

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.List;
import org.apache.hop.core.exception.HopException;

/**
 * The tools of one scope over HTTP: the same for every caller, such as the read tools, or made for
 * each caller, such as the propose tools, which keep every caller's proposals apart.
 */
public interface McpCallerTools {

  /** The tools as clients see them listed. They are the same for every caller. */
  List<SyncToolSpecification> definitions();

  /**
   * The tools to call for a caller.
   *
   * @throws HopException when the caller can't use them, with the reason
   */
  List<SyncToolSpecification> forCaller(McpCaller caller) throws HopException;

  /** Tools that are the same for every caller. */
  static McpCallerTools shared(List<SyncToolSpecification> tools) {
    List<SyncToolSpecification> copy = List.copyOf(tools);
    return new McpCallerTools() {
      @Override
      public List<SyncToolSpecification> definitions() {
        return copy;
      }

      @Override
      public List<SyncToolSpecification> forCaller(McpCaller caller) {
        return copy;
      }
    };
  }
}
