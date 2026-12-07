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
package org.apache.hop.lint;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;

/**
 * Normalizes Hop file paths so lint results match open editor filenames (local paths, VFS URIs).
 */
public final class LintPathUtils {

  private LintPathUtils() {}

  public static String normalizePath(String path) {
    if (Utils.isEmpty(path)) {
      return "";
    }

    String trimmed = path.trim();

    try {
      FileObject fileObject = HopVfs.getFileObject(trimmed);
      if (fileObject != null) {
        try {
          return fileObject.getName().getPath();
        } finally {
          fileObject.close();
        }
      }
    } catch (Exception ignored) {
      // Fall back to local file normalization below.
    }

    try {
      if (trimmed.startsWith("file:")) {
        java.net.URI uri = java.net.URI.create(trimmed);
        return new File(uri).getAbsolutePath();
      }
      return new File(trimmed).getAbsolutePath();
    } catch (Exception e) {
      return trimmed;
    }
  }

  /**
   * A file name as a local path, to compare it with a folder or make it relative to one. A plain
   * path is taken as it is, a {@code file:} URI (the name of a file opened through the VFS file
   * dialog) as the path it points to.
   *
   * <p>Unlike {@link #normalizePath}, this does not make up a path for a name that is not one: a
   * metadata finding's label such as {@code connection: prod} stays a relative name, and a name on
   * another file system gives null.
   *
   * @return the normalized path, or null when the name is empty or not a local path
   */
  public static Path toLocalPath(String name) {
    if (Utils.isEmpty(name)) {
      return null;
    }
    String trimmed = name.trim();
    if (trimmed.regionMatches(true, 0, "file:", 0, "file:".length())) {
      // VFS first: it also reads a URI with unencoded characters, as a typed PROJECT_HOME can be.
      try (FileObject fileObject = HopVfs.getFileObject(trimmed)) {
        return fileObject.getPath().normalize();
      } catch (Exception ignored) {
        // Read it as a plain URI below.
      }
      try {
        return Paths.get(URI.create(trimmed)).normalize();
      } catch (Exception e) {
        return null;
      }
    }
    if (trimmed.contains("://")) {
      return null;
    }
    try {
      return Paths.get(trimmed).normalize();
    } catch (Exception e) {
      return null;
    }
  }

  public static boolean pathsMatch(String a, String b) {
    if (Utils.isEmpty(a) || Utils.isEmpty(b)) {
      return false;
    }

    return normalizedPathsMatch(normalizePath(a), normalizePath(b));
  }

  /**
   * {@link #pathsMatch} for two paths that already went through {@link #normalizePath}, such as the
   * keys of the lint caches. It only compares the strings.
   *
   * <p>Normalizing resolves a VFS file object, which takes the lock of the file system it is on.
   * Doing that for every key of a cache, for every item of the Explorer, on the UI thread, froze
   * Hop GUI for as long as a background lint walked a large local folder: the walk takes that same
   * lock for each file it visits.
   */
  public static boolean normalizedPathsMatch(String normalizedA, String normalizedB) {
    if (Utils.isEmpty(normalizedA) || Utils.isEmpty(normalizedB)) {
      return false;
    }
    return normalizedA.equalsIgnoreCase(normalizedB);
  }

  /** Whether a file or folder is the folder given or lies somewhere below it. */
  public static boolean isWithin(File path, File folder) {
    if (path == null || folder == null) {
      return false;
    }
    try {
      return path.getCanonicalFile().toPath().startsWith(folder.getCanonicalFile().toPath());
    } catch (IOException e) {
      return path.getAbsoluteFile().toPath().startsWith(folder.getAbsoluteFile().toPath());
    }
  }

  /** Explorer passes the full VFS path as {@code path} and the basename as {@code name}. */
  public static String resolveExplorerFilePath(String path, String name) {
    if (Utils.isEmpty(path)) {
      return normalizePath(name);
    }

    String normalizedPath = normalizePath(path);
    if (!Utils.isEmpty(name)) {
      String lower = normalizedPath.toLowerCase();
      if (lower.endsWith(".hpl") || lower.endsWith(".hwf")) {
        return normalizedPath;
      }
      if (normalizedPath.endsWith("/" + name) || normalizedPath.endsWith("\\" + name)) {
        return normalizedPath;
      }
    }

    if (path.endsWith("/") || path.endsWith("\\")) {
      return normalizePath(path + name);
    }
    return normalizePath(path + "/" + name);
  }
}
