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

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSelectInfo;
import org.apache.commons.vfs2.FileSelector;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.w3c.dom.Node;

/**
 * The propose tools that serve the text of the project: search_files finds where a text is used,
 * such as a column or a URL, and get_file returns a file.
 *
 * <p>They serve pipelines and workflows, and the scripts and documentation next to them. Not the
 * metadata and configuration of the project, as any field of those can hold a secret, and not its
 * data. As the other propose tools do, they serve settings, such as SQL: the read tools never do.
 */
final class McpTextTools {
  static final String SEARCH_FILES = "search_files";
  static final String GET_FILE = "get_file";

  /** The extensions of the files that are served, next to those of pipelines and workflows. */
  static final Set<String> SCRIPTS = Set.of("sql", "sh", "bat", "ps1", "py", "js", "md", "adoc");

  static final int DEFAULT_MATCHES = 50;
  static final int MAX_MATCHES = 200;
  static final int DEFAULT_LINES = 1_000;
  static final int MAX_LINES = 5_000;

  /** What is larger is no script: it isn't searched or served. */
  static final int MAX_FILE_BYTES = 4 * 1024 * 1024;

  private static final int MAX_MATCH_CHARACTERS = 300;
  private static final int CHARACTERS_BEFORE_MATCH = 100;
  private static final int MAX_CHARACTERS = 200_000;

  private static final String TEXT = "text";
  private static final String PATH = "path";
  private static final String LIMIT = "limit";
  private static final String OFFSET = "offset";
  private static final String MORE = "more";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;
  private final McpRedactor redactor;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that aren't served; null for none
   * @param variables the variables of the active project
   * @param redactor what keeps secrets out
   */
  McpTextTools(
      String projectHome, Pattern excludedFiles, IVariables variables, McpRedactor redactor) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.redactor = redactor;
  }

  /** The tools. */
  List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    String scripts = scripts();
    return List.of(
        McpTools.projectSpecification(
            jsonMapper,
            SEARCH_FILES,
            "Find where the active Hop project uses a text, ignoring case: a column, a table, a"
                + " URL, a piece of SQL. Searches the settings of its pipelines and workflows as"
                + " they are now, and its scripts and documentation ("
                + scripts
                + "). Returns the path of each match with the line it is in: in a pipeline or"
                + " workflow the transform or action (part) and the property that has it, in"
                + " another file the number of the line. It doesn't search metadata, data and"
                + " configuration files, or what is redacted. 'more' is true when there are more"
                + " matches than the limit: a path narrows it down. 'notSearched' has the files"
                + " that can't be read.",
            """
            {"type": "object",
             "properties": {
               "text": {"type": "string", "minLength": 1},
               "path": {"type": "string",
                 "description": "Only this file or folder, relative to the project home, such as load"},
               "limit": {"type": "integer", "minimum": 1, "maximum": %d,
                 "description": "The most matches to return, %d by default"}},
             "required": ["text"]}
            """
                .formatted(MAX_MATCHES, DEFAULT_MATCHES),
            McpTools.READ_ONLY,
            null,
            redactor,
            this::searchFiles),
        McpTools.projectSpecification(
            jsonMapper,
            GET_FILE,
            "Get the text of a file of the active Hop project as it is now: a pipeline or workflow"
                + " as a whole, as XML, or a script or documentation ("
                + scripts
                + "). Returns the lines from the offset on, how many the file has (total) and how"
                + " many are returned (lines). A secret shows as [redacted] in a pipeline or"
                + " workflow, and as asterisks in another file. get_transform and get_action return"
                + " one part of a pipeline or workflow.",
            """
            {"type": "object",
             "properties": {
               "path": {"type": "string",
                 "description": "The file, relative to the project home, such as sql/orders.sql"},
               "offset": {"type": "integer", "minimum": 0,
                 "description": "Skip this many lines, none by default"},
               "limit": {"type": "integer", "minimum": 1, "maximum": %d,
                 "description": "The most lines to return, %d by default"}},
             "required": ["path"]}
            """
                .formatted(MAX_LINES, DEFAULT_LINES),
            McpTools.READ_ONLY,
            null,
            redactor,
            this::getFile));
  }

  private static String scripts() {
    return String.join(", ", SCRIPTS.stream().sorted().map(extension -> "." + extension).toList());
  }

  /**
   * A line of text and where it is.
   *
   * @param part the transform or action that has it, or null
   * @param property its property in a pipeline or workflow, or null
   * @param number the number of the line in another file, or 0
   */
  private record Line(String part, String property, int number, String text) {}

  Map<String, Object> searchFiles(Map<String, Object> arguments) throws HopException {
    String text = McpTools.text(arguments, TEXT);
    int limit = Math.clamp(McpTools.integer(arguments, LIMIT, DEFAULT_MATCHES), 1, MAX_MATCHES);
    String path = StringUtils.trimToNull(Objects.toString(arguments.get(PATH), null));
    Set<String> secrets = redactor.secretValues(variables);

    List<Map<String, Object>> matches = new ArrayList<>();
    List<String> skipped = new ArrayList<>();
    for (McpProposeTools.ProjectFile file : files(path)) {
      try {
        // Redacted first: a search can't tell what a secret is
        for (Line line : lines(file, redactor.redactLog(read(file), secrets))) {
          if (Strings.CI.contains(line.text(), text)) {
            matches.add(match(file, line, text));
          }
          if (matches.size() > limit) {
            break;
          }
        }
      } catch (HopException e) {
        skipped.add(file.path());
      }
      if (matches.size() > limit) {
        break;
      }
    }

    Map<String, Object> result = new LinkedHashMap<>();
    result.put("matches", matches.stream().limit(limit).toList());
    if (matches.size() > limit) {
      result.put(MORE, true);
    }
    if (!skipped.isEmpty()) {
      result.put("notSearched", skipped);
    }
    return result;
  }

  private static Map<String, Object> match(
      McpProposeTools.ProjectFile file, Line line, String text) {
    Map<String, Object> match = new LinkedHashMap<>();
    match.put(PATH, file.path());
    if (line.part() != null) {
      match.put("part", line.part());
    }
    if (line.property() != null) {
      match.put("property", line.property());
    } else {
      match.put("line", line.number());
    }
    String shown = line.text().strip();
    int from = Math.max(0, Strings.CI.indexOf(shown, text) - CHARACTERS_BEFORE_MATCH);
    match.put(TEXT, StringUtils.abbreviate(shown, "…", from, MAX_MATCH_CHARACTERS));
    return match;
  }

  Map<String, Object> getFile(Map<String, Object> arguments) throws HopException {
    McpProposeTools.ProjectFile file =
        McpProposeTools.projectFile(
            projectHome, excludedFiles, variables, McpTools.text(arguments, PATH), null);
    refuseOther(file.path());
    if (!isFile(file)) {
      throw new IllegalArgumentException("the project has no file '" + file.path() + "'");
    }
    int offset = Math.max(0, McpTools.integer(arguments, OFFSET, 0));
    int limit = Math.clamp(McpTools.integer(arguments, LIMIT, DEFAULT_LINES), 1, MAX_LINES);

    // What replaces a secret in a pipeline or workflow is refused when a change would write it
    String text =
        isDefinition(file.path())
            ? redactor.redactXml(read(file))
            : redactor.redactLog(read(file), redactor.secretValues(variables));
    List<String> lines = text.lines().toList();
    List<String> served = new ArrayList<>();
    int characters = 0;
    for (String line : lines.stream().skip(offset).limit(limit).toList()) {
      characters += line.length() + 1;
      if (characters > MAX_CHARACTERS && !served.isEmpty()) {
        break;
      }
      served.add(StringUtils.truncate(line, MAX_CHARACTERS));
    }

    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PATH, file.path());
    result.put("total", lines.size());
    result.put(OFFSET, offset);
    result.put("lines", served.size());
    result.put(TEXT, String.join("\n", served));
    return result;
  }

  private static boolean isDefinition(String path) {
    String name = path.toLowerCase(Locale.ROOT);
    return name.endsWith(McpProposeTools.PIPELINE_EXTENSION)
        || name.endsWith(McpProposeTools.WORKFLOW_EXTENSION);
  }

  private static boolean isServed(String path) {
    return isDefinition(path)
        || SCRIPTS.contains(StringUtils.substringAfterLast(path, ".").toLowerCase(Locale.ROOT));
  }

  private static void refuseOther(String path) {
    if (!isServed(path)) {
      throw new IllegalArgumentException(
          "'"
              + path
              + "' isn't served: only pipelines (.hpl), workflows (.hwf) and files that end in "
              + scripts());
    }
  }

  private static boolean isFile(McpProposeTools.ProjectFile file) throws HopException {
    try {
      return file.file().isFile();
    } catch (IOException e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
  }

  /**
   * The files to search, sorted by their path.
   *
   * @param path a file or folder of the project, or null for all of it
   */
  private List<McpProposeTools.ProjectFile> files(String path) throws HopException {
    FileObject home = HopVfs.getFileObject(projectHome, variables);
    FileObject start =
        path == null
            ? home
            : McpProposeTools.projectFile(
                    projectHome, excludedFiles, variables, StringUtils.stripEnd(path, "/\\"), null)
                .file();
    List<McpProposeTools.ProjectFile> files = new ArrayList<>();
    try {
      if (!start.exists()) {
        throw new IllegalArgumentException("the project has no file or folder '" + path + "'");
      }
      if (start.isFile()) {
        refuseOther(path);
      }
      FileObject[] found =
          start.findFiles(
              new FileSelector() {
                @Override
                public boolean includeFile(FileSelectInfo info) throws IOException {
                  return info.getFile().isFile();
                }

                @Override
                public boolean traverseDescendents(FileSelectInfo info) {
                  // .git and the like hold nothing of the project's own
                  return info.getDepth() == 0
                      || !info.getFile().getName().getBaseName().startsWith(".");
                }
              });
      for (FileObject file : found) {
        String relative = home.getName().getRelativeName(file.getName());
        if (isServed(relative)
            && !file.getName().getBaseName().startsWith(".")
            && !McpConfiguration.isExcluded(excludedFiles, relative)) {
          files.add(new McpProposeTools.ProjectFile(relative, file));
        }
      }
    } catch (IOException e) {
      throw new HopException("Unable to list the files of the project", e);
    }
    files.sort(Comparator.comparing(McpProposeTools.ProjectFile::path));
    return files;
  }

  private static String read(McpProposeTools.ProjectFile file) throws HopException {
    try (InputStream stream = HopVfs.getInputStream(file.file())) {
      byte[] bytes = stream.readNBytes(MAX_FILE_BYTES + 1);
      if (bytes.length > MAX_FILE_BYTES) {
        throw new HopException(
            "'" + file.path() + "' is larger than " + MAX_FILE_BYTES + " bytes: it isn't served");
      }
      return new String(bytes, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new HopException("Unable to read '" + file.path() + "'", e);
    }
  }

  private static List<Line> lines(McpProposeTools.ProjectFile file, String text) {
    List<Line> lines = new ArrayList<>();
    if (isDefinition(file.path())) {
      try {
        addValues(XmlHandler.loadXmlString(text).getDocumentElement(), null, null, lines);
        return lines;
      } catch (HopXmlException e) {
        // Searched as any other text, as somebody may be looking for what is wrong with it
      }
    }
    text.lines().forEach(line -> lines.add(new Line(null, null, lines.size() + 1, line)));
    return lines;
  }

  /** The values of an element, or of the elements below it. */
  private static void addValues(Node element, String part, String property, List<Line> lines) {
    boolean isValue = true;
    for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
      if (child.getNodeType() == Node.ELEMENT_NODE) {
        isValue = false;
        String name = child.getNodeName();
        String childPart = part == null ? partOf(child) : null;
        if (childPart == null) {
          addValues(child, part, property == null ? name : property + "." + name, lines);
        } else {
          addValues(child, childPart, null, lines);
        }
      }
    }
    if (isValue && property != null) {
      element
          .getTextContent()
          .lines()
          .forEach(line -> lines.add(new Line(part, property, 0, line)));
    }
  }

  /** The transform or action that an element holds, as validate_file names it, or null. */
  private static String partOf(Node element) {
    String type = element.getNodeName();
    if (!type.equals(TransformMeta.XML_TAG) && !type.equals(ActionMeta.XML_TAG)) {
      return null;
    }
    String name = XmlHandler.getTagValue(element, "name");
    return name == null
        ? null
        : type + " '" + name + "' (" + XmlHandler.getTagValue(element, "type") + ")";
  }
}
