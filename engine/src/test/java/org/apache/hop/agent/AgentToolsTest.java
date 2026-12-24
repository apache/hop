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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.agent.plugin.AgentToolPluginType;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class AgentToolsTest {
  private static final String SCHEMA =
      """
      {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}
      """;

  private static final List<Class<?>> REGISTERED =
      List.of(
          CountTool.class,
          AProposeTool.class,
          BadNameTool.class,
          NoScopeTool.class,
          NoDescriptionTool.class,
          TextSchemaTool.class,
          ArraySchemaTool.class,
          NotATool.class);

  @BeforeAll
  static void registerTheTools() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry.addPluginType(AgentToolPluginType.getInstance());
    for (Class<?> toolClass : REGISTERED) {
      PluginRegistry.getInstance()
          .registerPluginClass(toolClass.getName(), AgentToolPluginType.class, AgentTool.class);
    }
  }

  @AfterAll
  static void removeTheTools() {
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : new ArrayList<IPlugin>(registry.getPlugins(AgentToolPluginType.class))) {
      if (plugin.getClassMap().values().stream()
          .anyMatch(name -> name.startsWith(AgentToolsTest.class.getName()))) {
        registry.removePlugin(AgentToolPluginType.class, plugin);
      }
    }
  }

  /** A tool that works: what a plugin with a tool provides. */
  abstract static class TestTool implements IAgentTool {
    @Override
    public String getDescription() {
      return "Counts";
    }

    @Override
    public String getInputSchema() {
      return SCHEMA;
    }

    @Override
    public AgentToolScope getScope() {
      return AgentToolScope.READ;
    }

    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context) {
      return Map.of("count", arguments.size());
    }
  }

  @AgentTool(id = "test_count", name = "Count", description = "Counts the arguments")
  public static class CountTool extends TestTool {}

  @AgentTool(id = "test-a-propose")
  public static class AProposeTool extends TestTool {
    @Override
    public AgentToolScope getScope() {
      return AgentToolScope.PROPOSE;
    }
  }

  @AgentTool(id = "test count")
  public static class BadNameTool extends TestTool {}

  @AgentTool(id = "test_no_scope")
  public static class NoScopeTool extends TestTool {
    @Override
    public AgentToolScope getScope() {
      return null;
    }
  }

  @AgentTool(id = "test_no_description")
  public static class NoDescriptionTool extends TestTool {
    @Override
    public String getDescription() {
      return " ";
    }
  }

  @AgentTool(id = "test_text_schema")
  public static class TextSchemaTool extends TestTool {
    @Override
    public String getInputSchema() {
      return "takes a path";
    }
  }

  @AgentTool(id = "test_array_schema")
  public static class ArraySchemaTool extends TestTool {
    @Override
    public String getInputSchema() {
      return "{\"type\": \"array\"}";
    }
  }

  @AgentTool(id = "test_not_a_tool")
  public static class NotATool {}

  private static List<String> names(List<AgentTools.Loaded> tools) {
    return tools.stream().map(AgentTools.Loaded::name).filter(n -> n.startsWith("test")).toList();
  }

  @Test
  void thePluginType() {
    AgentToolPluginType type = AgentToolPluginType.getInstance();
    assertSame(type, AgentToolPluginType.getInstance());
    assertEquals("AGENT_TOOLS", type.getId());
    assertEquals("Agent tools", type.getName());
    assertTrue(HopEnvironment.getStandardPluginTypes().contains(type));

    IPlugin plugin =
        PluginRegistry.getInstance().getPlugin(AgentToolPluginType.class, "test_count");
    assertEquals("Count", plugin.getName());
    assertEquals("Counts the arguments", plugin.getDescription());
  }

  @Test
  void theToolsThatCanBeServedAreLoadedByName() throws Exception {
    List<AgentTools.Loaded> tools =
        AgentTools.load(PluginRegistry.getInstance(), new LogChannel("test"));
    assertEquals(List.of("test-a-propose", "test_count"), names(tools));

    IAgentTool count =
        tools.stream().filter(t -> t.name().equals("test_count")).findFirst().orElseThrow().tool();
    assertEquals(Map.of("count", 1), count.call(Map.of("path", "x.hpl"), null));
    assertTrue(count.needsProject());
    assertTrue(count.returnsProjectData());
    assertThrows(HopException.class, () -> count.apply(null, null));
  }

  @Test
  void whatMakesAToolUnusable() {
    assertNull(AgentTools.problem("test_count", new CountTool()));
    assertTrue(AgentTools.problem("test count", new CountTool()).contains("id"));
    assertTrue(AgentTools.problem("a".repeat(65), new CountTool()).contains("id"));
    assertTrue(AgentTools.problem("x", null).contains("IAgentTool"));
    assertTrue(AgentTools.problem("x", new NoScopeTool()).contains("scope"));
    assertTrue(AgentTools.problem("x", new NoDescriptionTool()).contains("description"));
    assertTrue(AgentTools.problem("x", new TextSchemaTool()).contains("not JSON"));
    assertTrue(AgentTools.problem("x", new ArraySchemaTool()).contains("type object"));
  }

  @Test
  void findingsAreNewUnlessTheFileHasThemAlready() {
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    ICheckResult old = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, "Old problem ", read);
    ICheckResult added = new CheckResult(ICheckResult.TYPE_RESULT_WARNING, "New problem", null);
    ICheckResult fine = new CheckResult(ICheckResult.TYPE_RESULT_OK, "All good", read);

    List<AgentToolFinding> findings =
        AgentToolFinding.compare(List.of(old, fine), List.of(fine, old, added));
    assertEquals(
        List.of(
            new AgentToolFinding(AgentToolFinding.ERROR, null, "read", "Old problem", false),
            new AgentToolFinding(AgentToolFinding.WARNING, null, null, "New problem", true)),
        findings);
    assertNull(AgentToolFinding.of(fine, false));
  }

  @Test
  void aChangeKeepsItsOwnLists() {
    List<String> warnings = new ArrayList<>(List.of("one"));
    AgentToolChange change =
        new AgentToolChange(
            "metadata",
            "rdbms",
            "metadata/rdbms/db.json",
            true,
            null,
            AgentToolChange.Format.JSON,
            "{}",
            "",
            warnings,
            null);
    warnings.add("two");
    assertEquals(List.of("one"), change.warnings());
    assertTrue(change.findings().isEmpty());
    assertFalse(change.create() && change.baseHash() != null);
  }
}
