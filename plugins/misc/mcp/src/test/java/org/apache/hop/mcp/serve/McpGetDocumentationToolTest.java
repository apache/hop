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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The pages of the user manual that get_documentation serves. */
class McpGetDocumentationToolTest {
  private final McpGetDocumentationTool tool = new McpGetDocumentationTool();
  private IAgentToolContext context;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    context = mock(IAgentToolContext.class);
    when(context.getMetadataProvider()).thenReturn(new MemoryMetadataProvider());
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> call(Map<String, Object> arguments) throws HopException {
    return (Map<String, Object>) tool.call(arguments, context);
  }

  private String refusal(Map<String, Object> arguments) {
    return assertThrows(IllegalArgumentException.class, () -> call(arguments)).getMessage();
  }

  @Test
  void thePageOfATransformIsItsTextAlone() throws HopException {
    Map<String, Object> dummy = call(Map.of("kind", "transform", "id", "Dummy"));

    assertEquals("pipeline/transforms/dummy.adoc", dummy.get("page"));
    assertTrue(dummy.get("url").toString().endsWith("/pipeline/transforms/dummy.html"));
    String text = dummy.get("text").toString();
    assertTrue(text.startsWith("= "), text);
    assertTrue(text.contains("== Options"), text);
    assertFalse(text.contains("Licensed to the Apache"), text);
    assertFalse(text.contains(":language:"), text);
    assertFalse(text.contains("image:"), text);
    assertNull(dummy.get("cut"));
  }

  @Test
  void actionsMetadataTypesAndDatabasesHaveAPageToo() throws HopException {
    assertEquals(
        "workflow/actions/start.adoc", call(Map.of("kind", "action", "id", "SPECIAL")).get("page"));
    Map<String, Object> connection = call(Map.of("kind", "metadata", "id", "rdbms"));
    assertEquals("metadata-types/rdbms-connection.adoc", connection.get("page"));
    assertEquals(
        "database/databases/sqlite.adoc",
        call(Map.of("kind", "database", "id", "SQLITE")).get("page"));
  }

  @Test
  void aLinkOfAPageOrAnAddressOfTheWebSiteGivesItsPage() throws HopException {
    for (String path :
        List.of(
            "metadata-types/variable-resolver/index.adoc",
            "/metadata-types/variable-resolver/",
            "metadata-types/variable-resolver/index.html#_options")) {
      assertEquals(
          "metadata-types/variable-resolver/index.adoc", call(Map.of("page", path)).get("page"));
    }
  }

  @Test
  void aPageHasTheSnippetsItIncludes() throws HopException {
    // This section is a heading and the snippet it includes
    String text =
        call(Map.of("page", "pipeline/formatting-values.adoc", "section", "Rounding"))
            .get("text")
            .toString();

    assertFalse(text.contains("include::"), text);
    assertTrue(text.contains("Half"), text);
    assertFalse(text.contains("Common mistakes"), text);
  }

  @Test
  void aPageHasTheValuesOfTheAttributesItRefersTo() throws HopException {
    // Of the page itself, which writes a named parameter with them
    String text =
        McpManual.page("pipeline/transforms/tableinput.adoc")
            .section("Use Fields from a Previous Transform");
    assertTrue(text.contains("changed_date >= {fromDate};"), text);

    // Of all pages
    text = McpManual.page("supported-jvms.adoc").text();
    assertTrue(Pattern.compile("runtimes for version \\d+").matcher(text).find(), text);
  }

  /** Nearly all pages of databases start with an anchor, and then their attributes. */
  @Test
  void aPageThatStartsWithAnAnchorHasItsDescription() throws HopException {
    McpManual.Page page = McpManual.page("database/databases/sqlite.adoc");

    assertTrue(page.description().startsWith("Connect Apache Hop to SQLite"), page.description());
    assertTrue(page.text().startsWith("= "), page.text());
  }

  @Test
  void aLongPageIsCutAtASectionAndNamesTheOthers() throws HopException {
    Map<String, Object> page = call(Map.of("page", "pipeline/transforms/formula.adoc"));
    assertEquals(true, page.get("cut"));
    assertTrue(page.get("text").toString().length() <= McpGetDocumentationTool.MAX_TEXT);
    List<?> sections = (List<?>) page.get("sections");
    assertTrue(sections.contains("DATEVALUE"), sections.toString());

    Map<String, Object> section =
        call(Map.of("page", "pipeline/transforms/formula.adoc", "section", "datevalue"));
    String text = section.get("text").toString();
    assertTrue(text.contains("DATEVALUE"), text);
    assertFalse(text.contains("= DAYS360"), text);
    assertNull(section.get("cut"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void aSearchPutsThePagesWithTheWordsInTheirTitleFirst() throws HopException {
    List<Map<String, Object>> pages =
        (List<Map<String, Object>>) call(Map.of("search", "error handling")).get("pages");

    assertEquals("pipeline/errorhandling.adoc", pages.getFirst().get("page"));
    assertTrue(pages.size() <= McpGetDocumentationTool.MAX_FOUND);
    assertEquals(List.of(), call(Map.of("search", "xyzzy plugh")).get("pages"));
  }

  @Test
  void everyPageOfTheNavigationCanBeRead() throws HopException {
    Set<String> paths = McpManual.paths();
    assertTrue(paths.size() > 500, "pages: " + paths.size());
    List<String> wrong = new ArrayList<>();
    for (String path : paths) {
      McpManual.Page page = McpManual.page(path);
      if (page == null
          || page.title().isEmpty()
          || page.text().contains("include::")
          || page.text().contains(":description:")
          || page.text().contains("-version}")) {
        wrong.add(path);
      }
    }
    assertEquals(List.of(), wrong);
  }

  @Test
  void whatIsNotInTheManualIsRefused() {
    for (String path :
        List.of("../nav.adoc", "pipeline/../../nav.adoc", "..", "/etc/passwd", "a b.adoc", "x")) {
      assertTrue(refusal(Map.of("page", path)).contains("has no page"), path);
    }
    assertTrue(
        refusal(Map.of("kind", "transform", "id", "NoSuchTransform")).contains("NoSuchTransform"));
    assertTrue(refusal(Map.of("kind", "metadata", "id", "no-such-type")).contains("no-such-type"));
    assertTrue(refusal(Map.of("kind", "engine", "id", "Local")).contains("'kind' is"));
    assertTrue(
        refusal(Map.of("page", "pipeline/errorhandling.adoc", "section", "None"))
            .contains("has no section"));
  }

  @Test
  void itTakesOneWayToNameAPage() {
    assertTrue(refusal(Map.of()).startsWith("Give kind and id"));
    assertTrue(refusal(Map.of("kind", "transform")).startsWith("Give both"));
    assertTrue(refusal(Map.of("id", "Dummy")).startsWith("Give both"));
    assertTrue(
        refusal(Map.of("kind", "transform", "id", "Dummy", "search", "dummy"))
            .startsWith("Give kind and id"));
  }
}
