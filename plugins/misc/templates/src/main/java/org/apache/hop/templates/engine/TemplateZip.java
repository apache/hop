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

package org.apache.hop.templates.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;
import org.apache.hop.core.exception.HopException;

/**
 * Unzips template archives without trusting them, and zips template folders.
 *
 * <p>An entry is refused when its name is absolute, has a drive letter or a backslash, climbs out
 * with {@code ..}, or when the archive has too many entries or unpacks to too many bytes. Nothing
 * is executed and no file permissions are kept.
 */
public final class TemplateZip {

  /** The most entries an archive may have. */
  public static final int MAX_ENTRIES = 20_000;

  /** The most bytes an archive may unpack to. */
  public static final long MAX_UNPACKED_BYTES = 512L * 1024 * 1024;

  private TemplateZip() {}

  /**
   * Unzip {@code zip} into {@code target}, which must be empty or missing.
   *
   * @return the relative paths of the files written
   */
  public static List<String> unzip(Path zip, Path target) throws HopException {
    return unzip(zip, target, MAX_ENTRIES, MAX_UNPACKED_BYTES);
  }

  static List<String> unzip(Path zip, Path target, int maxEntries, long maxBytes)
      throws HopException {
    List<String> written = new ArrayList<>();
    Path root = target.toAbsolutePath().normalize();
    long total = 0;
    int count = 0;
    try (ZipFile file = new ZipFile(zip.toFile())) {
      Files.createDirectories(root);
      Enumeration<? extends ZipEntry> entries = file.entries();
      while (entries.hasMoreElements()) {
        ZipEntry entry = entries.nextElement();
        if (++count > maxEntries) {
          throw new HopException("The archive has more than " + maxEntries + " entries");
        }
        String name = checkedName(entry.getName());
        if (name.toLowerCase(Locale.ROOT).startsWith("__macosx/")) {
          // Finder adds these to archives made on a Mac; they are not part of the template.
          continue;
        }
        Path path = root.resolve(name).normalize();
        if (!path.startsWith(root) || path.equals(root)) {
          throw new HopException("Archive entry outside the template: " + entry.getName());
        }
        if (entry.isDirectory()) {
          Files.createDirectories(path);
          continue;
        }
        Files.createDirectories(path.getParent());
        try (InputStream in = file.getInputStream(entry);
            OutputStream out = Files.newOutputStream(path)) {
          byte[] buffer = new byte[64 * 1024];
          int read;
          while ((read = in.read(buffer)) >= 0) {
            total += read;
            if (total > maxBytes) {
              throw new HopException("The archive unpacks to more than " + maxBytes + " bytes");
            }
            out.write(buffer, 0, read);
          }
        }
        written.add(root.relativize(path).toString().replace('\\', '/'));
      }
    } catch (HopException e) {
      throw e;
    } catch (IOException e) {
      throw new HopException("Unable to unzip template archive " + zip, e);
    }
    return written;
  }

  /** The entry name if it is a safe relative path. */
  static String checkedName(String name) throws HopException {
    if (name == null || name.isBlank()) {
      throw new HopException("Archive entry without a name");
    }
    if (name.indexOf('\\') >= 0
        || name.startsWith("/")
        || name.matches("^[A-Za-z]:.*")
        || name.indexOf('\0') >= 0) {
      throw new HopException("Unsafe archive entry name: " + name);
    }
    for (String segment : name.split("/")) {
      if (segment.equals("..")) {
        throw new HopException("Unsafe archive entry name: " + name);
      }
    }
    return name;
  }

  /** Zip the files of a template folder; {@code files} are relative to {@code folder}. */
  public static void zip(Path folder, List<String> files, Path zip) throws HopException {
    try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zip))) {
      for (String file : files) {
        ZipEntry entry = new ZipEntry(checkedName(file));
        // A fixed time keeps the archive, and so its sha256, the same for the same files.
        entry.setTime(0L);
        out.putNextEntry(entry);
        Files.copy(folder.resolve(file), out);
        out.closeEntry();
      }
    } catch (HopException e) {
      throw e;
    } catch (IOException e) {
      throw new HopException("Unable to write template archive " + zip, e);
    }
  }
}
