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

package org.apache.hop.mcp.harvest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class McpIdsTest {

  @Test
  void separatorsInNamesAreEscaped() {
    assertEquals("a%3Ab%2Fc%23d%25e", McpIds.escape("a:b/c#d%e"));
    // A path keeps its folders
    assertEquals("sub/a%3Ab.hpl", McpIds.escapePath("sub/a:b.hpl"));
    assertEquals("", McpIds.escape(null));
  }

  @Test
  void idsOfDifferentThingsDiffer() {
    assertNotEquals(
        McpIds.fileNode(McpIds.LABEL_PIPELINE, "a:b", "c.hpl"),
        McpIds.fileNode(McpIds.LABEL_PIPELINE, "a", "b:c.hpl"));
    assertNotEquals(
        McpIds.metadataNode("a", "rdbms", "b/c"), McpIds.metadataNode("a", "rdbms/b", "c"));
    assertNotEquals(McpIds.variableNode("a:b", "c"), McpIds.variableNode("a", "b:c"));
    assertNotEquals(
        McpIds.partNode(McpIds.LABEL_TRANSFORM, "p", "x.hpl#y", "z"),
        McpIds.partNode(McpIds.LABEL_TRANSFORM, "p", "x.hpl", "y#z"));
  }

  @Test
  void aProjectsSourcesDontStartWithAnotherProjectsPrefix() {
    assertFalse(McpIds.projectSource("sales:eu").startsWith(McpIds.projectPrefix("sales")));
    assertFalse(
        McpIds.metadataSource("p", "rdbms-x", "a")
            .startsWith(McpIds.metadataTypeSourcePrefix("p", "rdbms")));
  }

  @Test
  void aNodeIdTellsItsLayer() {
    String type = McpIds.runtimeNode(McpIds.LABEL_TRANSFORM_TYPE, "Dummy");
    assertTrue(McpIds.isRuntimeNode(type));
    assertFalse(McpIds.isProjectNode(type, "Dummy"));

    String transform = McpIds.partNode(McpIds.LABEL_TRANSFORM, "sales", "a.hpl", "t");
    assertFalse(McpIds.isRuntimeNode(transform));
    assertTrue(McpIds.isProjectNode(transform, "sales"));
    assertTrue(McpIds.isProjectNode(McpIds.projectNode("sales"), "sales"));
    // Project sales:eu is not part of project sales, and the other way round
    assertFalse(McpIds.isProjectNode(McpIds.variableNode("sales:eu", "V"), "sales"));
    assertFalse(McpIds.isProjectNode(McpIds.variableNode("sales", "V"), "sales:eu"));
    assertTrue(McpIds.isProjectNode(McpIds.variableNode("sales:eu", "V"), "sales:eu"));
    assertFalse(McpIds.isProjectNode(transform, null));
    assertFalse(McpIds.isRuntimeNode(null));
    assertFalse(McpIds.isRuntimeNode("unknown:x"));
  }
}
