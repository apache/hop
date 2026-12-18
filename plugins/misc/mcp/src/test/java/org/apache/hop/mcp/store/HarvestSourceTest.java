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

package org.apache.hop.mcp.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HarvestSourceTest {

  private static HarvestNode node(String id, Map<String, String> properties, String text) {
    return new HarvestNode(id, "p", "label", "name", "s", properties, text);
  }

  @Test
  void theHashDoesNotDependOnOrder() {
    Map<String, String> ab = new LinkedHashMap<>();
    ab.put("a", "1");
    ab.put("b", "2");
    Map<String, String> ba = new LinkedHashMap<>();
    ba.put("b", "2");
    ba.put("a", "1");
    HarvestSource one =
        new HarvestSource(
            "s",
            List.of(node("x", ab, null), node("y", Map.of(), null)),
            List.of(new HarvestEdge("x", "E", "y"), new HarvestEdge("y", "E", "x")));
    HarvestSource two =
        new HarvestSource(
            "s",
            List.of(node("y", Map.of(), null), node("x", ba, null)),
            List.of(new HarvestEdge("y", "E", "x"), new HarvestEdge("x", "E", "y")));
    assertEquals(one.contentHash(), two.contentHash());
  }

  @Test
  void theHashChangesWithTheContent() {
    HarvestSource base =
        new HarvestSource("s", List.of(node("x", Map.of("a", "1"), "t")), List.of());
    String hash = base.contentHash();
    assertNotEquals(
        hash,
        new HarvestSource("s", List.of(node("x", Map.of("a", "2"), "t")), List.of()).contentHash());
    assertNotEquals(
        hash,
        new HarvestSource("s", List.of(node("x", Map.of("a", "1"), "u")), List.of()).contentHash());
    assertNotEquals(
        hash,
        new HarvestSource(
                "s",
                List.of(node("x", Map.of("a", "1"), "t")),
                List.of(new HarvestEdge("x", "E", "z")))
            .contentHash());
    assertNotEquals(
        hash,
        new HarvestSource("s2", List.of(node("x", Map.of("a", "1"), "t")), List.of())
            .contentHash());
    assertNotEquals(
        hash,
        new HarvestSource("s", "p", List.of(node("x", Map.of("a", "1"), "t")), List.of())
            .contentHash());
  }
}
