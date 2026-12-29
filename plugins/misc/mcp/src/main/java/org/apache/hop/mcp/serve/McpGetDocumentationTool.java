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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.metadata.api.HopMetadata;

/**
 * {@code get_documentation}: a page of the Hop user manual, such as the one of a transform. The
 * schemas say which properties there are; the manual says what each is for and the values it takes.
 */
@AgentTool(
    id = McpGetDocumentationTool.ID,
    name = "Documentation",
    description = "A page of the Hop user manual, such as the one of a transform")
public class McpGetDocumentationTool implements IAgentTool {
  static final String ID = "get_documentation";

  /** The longest text it returns: a longer page is cut at a section, and names its sections. */
  static final int MAX_TEXT = 30_000;

  static final int MAX_FOUND = 20;

  private static final String KIND = "kind";
  private static final String PLUGIN_ID = "id";
  private static final String PAGE = "page";
  private static final String SECTION = "section";
  private static final String SEARCH = "search";

  static final String DESCRIPTION =
      "Read the Hop user manual of this version: what a transform, an action, a metadata type or a"
          + " database type does, what each of its options is for and the values it takes. Read it"
          + " before you set properties whose meaning or values "
          + McpComponentTools.GET_COMPONENT_SCHEMA
          + " or "
          + McpMetadataTools.GET_METADATA_SCHEMA
          + " don't tell. The manual names an option by its label in Hop GUI, so match it with the"
          + " property key. Give kind and id for the page of a plugin; page for the page at a path,"
          + " as the xref: links in the text give it; or search for the pages about something, such"
          + " as 'error handling' or 'environment variables'. A long page is cut: 'sections' has"
          + " the titles to ask for with section. The text is AsciiDoc.";

  static final String INPUT_SCHEMA =
      """
      {"type": "object",
       "properties": {
         "kind": {"type": "string", "enum": ["transform", "action", "metadata", "database"],
           "description": "What the id is of"},
         "id": {"type": "string",
           "description": "The id of a transform, action or database plugin, such as FilterRows, or the key of a metadata type, such as rest-connection"},
         "page": {"type": "string",
           "description": "The path of a page, such as pipeline/errorhandling.adoc"},
         "section": {"type": "string",
           "description": "With kind and id or with page: only the section with this title"},
         "search": {"type": "string",
           "description": "Words to look for: returns the pages that have them all"}}}
      """;

  @Override
  public String getDescription() {
    return DESCRIPTION;
  }

  @Override
  public String getInputSchema() {
    return INPUT_SCHEMA;
  }

  @Override
  public AgentToolScope getScope() {
    return AgentToolScope.READ;
  }

  /** The manual is of the Hop installation. */
  @Override
  public boolean needsProject() {
    return false;
  }

  /** The manual is Hop's own text. */
  @Override
  public boolean returnsProjectData() {
    return false;
  }

  @Override
  public Object call(Map<String, Object> arguments, IAgentToolContext context) throws HopException {
    if (!McpManual.isAvailable()) {
      throw new HopException(
          "This Hop installation doesn't have the user manual: see " + Const.getBaseDocUrl());
    }
    String kind = text(arguments, KIND);
    String id = text(arguments, PLUGIN_ID);
    String page = text(arguments, PAGE);
    String search = text(arguments, SEARCH);
    boolean plugin = kind != null || id != null;
    if ((plugin ? 1 : 0) + (page == null ? 0 : 1) + (search == null ? 0 : 1) != 1) {
      throw new IllegalArgumentException("Give kind and id, or page, or search");
    }
    if (search != null) {
      return found(search);
    }
    if (page != null) {
      McpManual.Page found = McpManual.page(page);
      if (found == null) {
        throw new IllegalArgumentException(
            "The manual has no page '" + page + "': search finds pages by the words in them");
      }
      return result(found, text(arguments, SECTION));
    }
    if (kind == null || id == null) {
      throw new IllegalArgumentException("Give both kind and id");
    }
    String url = documentationUrl(kind, id, context);
    McpManual.Page found =
        url != null && url.startsWith(Const.getBaseDocUrl())
            ? McpManual.page(url.substring(Const.getBaseDocUrl().length()))
            : null;
    if (found == null) {
      throw new IllegalArgumentException(
          "The manual has no page for "
              + kind
              + " '"
              + id
              + "'"
              + (StringUtils.isEmpty(url) ? "" : ": its documentation is at " + url));
    }
    return result(found, text(arguments, SECTION));
  }

  /** The documentation of a plugin, or null when it gives none. */
  private static String documentationUrl(String kind, String id, IAgentToolContext context) {
    Class<? extends IPluginType> pluginType =
        switch (kind.toLowerCase(Locale.ROOT)) {
          case McpComponentTools.TRANSFORM -> TransformPluginType.class;
          case McpComponentTools.ACTION -> ActionPluginType.class;
          case "database" -> DatabasePluginType.class;
          case "metadata" -> null;
          default ->
              throw new IllegalArgumentException(
                  "'kind' is transform, action, metadata or database, not '" + kind + "'");
        };
    if (pluginType == null) {
      String url =
          McpMetadataTools.metadataClass(context.getMetadataProvider(), id)
              .getAnnotation(HopMetadata.class)
              .documentationUrl();
      return url.isEmpty() ? null : Const.getDocUrl(url);
    }
    IPlugin plugin = PluginRegistry.getInstance().findPluginWithId(pluginType, id);
    if (plugin == null) {
      throw new IllegalArgumentException(
          "There is no " + kind + " plugin with id '" + id + "' in this Hop installation");
    }
    return plugin.getDocumentationUrl();
  }

  private static Map<String, Object> result(McpManual.Page page, String section) {
    String text = page.text();
    boolean cut = false;
    if (section != null) {
      text = page.section(section);
      if (text == null) {
        throw new IllegalArgumentException(
            "'" + page.path() + "' has no section '" + section + "': it has " + page.sections());
      }
    }
    if (text.length() > MAX_TEXT) {
      cut = true;
      text = section == null ? page.start(MAX_TEXT) : text.substring(0, MAX_TEXT);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PAGE, page.path());
    result.put("title", page.title());
    result.put("url", url(page));
    if (cut) {
      result.put("cut", true);
      result.put("sections", page.sections());
    }
    result.put("text", text);
    return result;
  }

  private static Map<String, Object> found(String search) throws HopException {
    List<Map<String, Object>> pages = new ArrayList<>();
    for (McpManual.Page page : McpManual.search(search, MAX_FOUND)) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put(PAGE, page.path());
      row.put("title", page.title());
      if (!page.description().isEmpty()) {
        row.put("description", page.description());
      }
      pages.add(row);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("pages", pages);
    return result;
  }

  private static String url(McpManual.Page page) {
    return Const.getDocUrl(StringUtils.removeEnd(page.path(), ".adoc") + ".html");
  }

  private static String text(Map<String, Object> arguments, String name) {
    Object value = arguments.get(name);
    return value == null || StringUtils.isBlank(value.toString()) ? null : value.toString().trim();
  }
}
