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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.commons.io.ByteOrderMark;
import org.apache.commons.io.input.BOMInputStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.commons.vfs2.provider.local.LocalFileName;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.serve.McpProposeTools.ProjectFile;

/**
 * The files of a project that {@link McpTextTools} serves: its pipelines and workflows, and the
 * scripts and documentation next to them.
 *
 * <p>A file is only served when it is in the project itself. A project can come from anywhere, and
 * a link in it can lead to any file of whoever runs this server, such as a private key.
 */
final class McpTextFiles {
  /** The extensions of the files that are served, next to those of pipelines and workflows. */
  static final Set<String> SCRIPTS = Set.of("sql", "sh", "bat", "ps1", "py", "js", "md", "adoc");

  /** What is larger is no script: it isn't served. */
  static final int MAX_FILE_BYTES = 4 * 1024 * 1024;

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that aren't served; null for none
   * @param variables the variables of the active project
   */
  McpTextFiles(String projectHome, Pattern excludedFiles, IVariables variables) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
  }

  /** The extensions of the scripts and documentation, as the tools name them. */
  static String scripts() {
    return String.join(", ", SCRIPTS.stream().sorted().map(extension -> "." + extension).toList());
  }

  static boolean isDefinition(String path) {
    String name = path.toLowerCase(Locale.ROOT);
    return name.endsWith(McpProposeTools.PIPELINE_EXTENSION)
        || name.endsWith(McpProposeTools.WORKFLOW_EXTENSION);
  }

  private static boolean isServed(String path) {
    return isDefinition(path)
        || SCRIPTS.contains(StringUtils.substringAfterLast(path, ".").toLowerCase(Locale.ROOT));
  }

  /** A file, by its path relative to the project home. */
  ProjectFile get(String path) throws HopException {
    ProjectFile file =
        McpProposeTools.projectFile(projectHome, excludedFiles, variables, path, null);
    if (!isServed(file.path())) {
      throw new IllegalArgumentException(
          "'"
              + file.path()
              + "' isn't served: only pipelines (.hpl), workflows (.hwf) and files that end in "
              + scripts());
    }
    try {
      if (!file.file().isFile()) {
        throw new IllegalArgumentException("the project has no file '" + file.path() + "'");
      }
      refuseOutside(file);
    } catch (IOException e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
    return file;
  }

  /**
   * What a search goes through.
   *
   * @param files the files, sorted by their path
   * @param skipped the paths of what it can't: a folder that can't be listed, and links to a folder
   *     or out of the project
   */
  record Found(List<ProjectFile> files, List<String> skipped) {}

  /**
   * The files in the project, or in a part of it. Not those in a hidden folder, such as {@code
   * .git}: it holds nothing of the project's own.
   *
   * @param path a file or folder, relative to the project home, or null for all of it
   */
  Found find(String path) throws HopException {
    ProjectFile start =
        path == null
            ? new ProjectFile("", HopVfs.getFileObject(projectHome, variables))
            : McpProposeTools.projectFile(
                projectHome, excludedFiles, variables, StringUtils.stripEnd(path, "/\\"), null);
    try {
      if (!start.file().exists()) {
        throw new IllegalArgumentException("the project has no file or folder '" + path + "'");
      }
      if (start.file().isFile()) {
        return new Found(List.of(get(start.path())), List.of());
      }
      refuseOutside(start);
    } catch (IOException e) {
      throw new HopException("Unable to find '" + path + "' in the project home", e);
    }

    Found found = new Found(new ArrayList<>(), new ArrayList<>());
    Deque<ProjectFile> folders = new ArrayDeque<>(List.of(start));
    while (!folders.isEmpty()) {
      ProjectFile folder = folders.pop();
      try {
        for (FileObject child : folder.file().getChildren()) {
          String name = child.getName().getBaseName();
          String childPath = folder.path().isEmpty() ? name : folder.path() + "/" + name;
          if (!name.startsWith(".")) {
            add(new ProjectFile(childPath, child), found, folders);
          }
        }
      } catch (IOException e) {
        found.skipped().add(folder.path());
      }
    }
    found.files().sort(Comparator.comparing(ProjectFile::path));
    return found;
  }

  private void add(ProjectFile child, Found found, Deque<ProjectFile> folders)
      throws HopException, IOException {
    if (child.file().isFolder()) {
      // What a link leads to is searched where it is, and a link can lead to a folder it is in
      if (isLink(child.file())) {
        found.skipped().add(child.path());
      } else {
        folders.push(child);
      }
    } else if (isServed(child.path())
        && !McpConfiguration.isExcluded(excludedFiles, child.path())
        && child.file().isFile()) {
      if (isLink(child.file()) && !isInProject(child.file())) {
        found.skipped().add(child.path());
      } else {
        found.files().add(child);
      }
    }
  }

  private void refuseOutside(ProjectFile file) throws HopException, IOException {
    if (!isInProject(file.file())) {
      throw new IllegalArgumentException(
          "'" + file.path() + "' isn't served: a link in it leads out of the project");
    }
  }

  private boolean isInProject(FileObject file) throws HopException, IOException {
    return !(file instanceof LocalFile)
        || localPath(file)
            .toRealPath()
            .startsWith(localPath(HopVfs.getFileObject(projectHome, variables)).toRealPath());
  }

  private static boolean isLink(FileObject file) throws IOException {
    return file.isSymbolicLink()
        || file instanceof LocalFile && Files.isSymbolicLink(localPath(file));
  }

  /** As VFS finds the file: any name, also one that isn't valid in a URI, and a Windows share. */
  private static Path localPath(FileObject file) throws IOException {
    LocalFileName name = (LocalFileName) file.getName();
    return Path.of(name.getRootFile() + name.getPathDecoded());
  }

  /** The text of a file. */
  String read(ProjectFile file) throws HopException {
    try (BOMInputStream stream =
        BOMInputStream.builder()
            .setInputStream(HopVfs.getInputStream(file.file()))
            .setByteOrderMarks(ByteOrderMark.UTF_8, ByteOrderMark.UTF_16LE, ByteOrderMark.UTF_16BE)
            .get()) {
      byte[] bytes = stream.readNBytes(MAX_FILE_BYTES + 1);
      if (bytes.length > MAX_FILE_BYTES) {
        throw new HopException(
            "'" + file.path() + "' is larger than " + MAX_FILE_BYTES + " bytes: it isn't served");
      }
      String text = decode(bytes, stream.getBOMCharsetName());
      if (text.indexOf('\0') >= 0) {
        throw new HopException("'" + file.path() + "' holds no text that can be read");
      }
      return text;
    } catch (IOException e) {
      throw new HopException("Unable to read '" + file.path() + "'", e);
    }
  }

  /**
   * @param charset what the mark at the start of the file says, as some programs on Windows write
   *     UTF-16; null for a file without one: UTF-8, or else a set with a character for every byte
   */
  private static String decode(byte[] bytes, String charset) {
    try {
      return Charset.forName(StringUtils.defaultString(charset, StandardCharsets.UTF_8.name()))
          .newDecoder()
          .decode(ByteBuffer.wrap(bytes))
          .toString();
    } catch (CharacterCodingException e) {
      return new String(bytes, StandardCharsets.ISO_8859_1);
    }
  }
}
