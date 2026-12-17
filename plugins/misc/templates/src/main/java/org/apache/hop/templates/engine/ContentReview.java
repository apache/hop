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

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;

/**
 * Lists what a user should look at before adding a template: scripts, shell commands, SQL, calls to
 * other systems, deletes, and file paths outside the project. Templates never run anything when
 * they are added; this is about what runs later.
 */
public final class ContentReview {

  /** Transform plugin ids worth a look, with what they do. */
  static final Map<String, String> TRANSFORMS =
      Map.ofEntries(
          Map.entry("ScriptValueMod", "JavaScript transform"),
          Map.entry("UserDefinedJavaClass", "Java class transform"),
          Map.entry("Janino", "Java expression transform"),
          Map.entry("JavaFilter", "Java filter transform"),
          Map.entry("ExecSql", "SQL script transform"),
          Map.entry("ExecSqlRow", "SQL script transform"),
          Map.entry("ExecProcess", "process transform"),
          Map.entry("SSH", "SSH transform"),
          Map.entry("Rest", "REST client transform"),
          Map.entry("Http", "HTTP client transform"),
          Map.entry("HttpPost", "HTTP post transform"),
          Map.entry("WebServiceLookup", "web service transform"));

  /** Action plugin ids worth a look, with what they do. */
  static final Map<String, String> ACTIONS =
      Map.ofEntries(
          Map.entry("SHELL", "Shell action"),
          Map.entry("EVAL", "JavaScript action"),
          Map.entry("SQL", "SQL action"),
          Map.entry("HTTP", "HTTP action"),
          Map.entry("DELETE_FILE", "Delete file action"),
          Map.entry("DELETE_FILES", "Delete files action"),
          Map.entry("DELETE_FOLDERS", "Delete folders action"));

  private static final Pattern TRANSFORM =
      Pattern.compile(
          "<transform>\\s*<name>([^<]*)</name>\\s*<type>([^<]*)</type>", Pattern.MULTILINE);
  private static final Pattern ACTION =
      Pattern.compile("<action>\\s*<name>([^<]*)</name>[\\s\\S]*?<type>([^<]*)</type>");
  private static final Pattern VALUE = Pattern.compile(">([^<>]{2,400})<");

  private ContentReview() {}

  public static List<ReviewItem> review(TemplatePackage templatePackage) throws HopException {
    List<ReviewItem> items = new ArrayList<>();
    for (String file : templatePackage.getFiles()) {
      String lower = file.toLowerCase(Locale.ROOT);
      if (!lower.endsWith(".hpl") && !lower.endsWith(".hwf")) {
        continue;
      }
      String xml = read(templatePackage, file);
      items.addAll(review(file, xml));
    }
    return items;
  }

  static List<ReviewItem> review(String file, String xml) {
    List<ReviewItem> items = new ArrayList<>();
    Matcher transform = TRANSFORM.matcher(xml);
    while (transform.find()) {
      String what = TRANSFORMS.get(transform.group(2).trim());
      if (what != null) {
        items.add(new ReviewItem(file, what + " '" + unescape(transform.group(1)) + "'"));
      }
    }
    Matcher action = ACTION.matcher(xml);
    while (action.find()) {
      String what = ACTIONS.get(action.group(2).trim());
      if (what != null) {
        items.add(new ReviewItem(file, what + " '" + unescape(action.group(1)) + "'"));
      }
    }
    Set<String> paths = new LinkedHashSet<>();
    Matcher value = VALUE.matcher(xml);
    while (value.find()) {
      String text = unescape(value.group(1).trim());
      if (isOutsideProject(text)) {
        paths.add(text);
      }
    }
    for (String path : paths) {
      items.add(new ReviewItem(file, "path outside the project: " + path));
    }
    return items;
  }

  /** An absolute path, a Windows drive path or a path that climbs out with {@code ..}. */
  static boolean isOutsideProject(String text) {
    if (text.contains(" ") || text.contains("\n") || text.startsWith("${")) {
      return false;
    }
    if (text.matches("^[A-Za-z]:[\\\\/].*")) {
      return true;
    }
    if (text.startsWith("../") || text.contains("/../")) {
      return true;
    }
    return text.matches("^/[A-Za-z0-9._-]+/.*");
  }

  private static String read(TemplatePackage templatePackage, String file) throws HopException {
    try (InputStream in = HopVfs.getInputStream(templatePackage.resolve(file))) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read " + file + " in the template", e);
    }
  }

  private static String unescape(String text) {
    return text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&");
  }
}
