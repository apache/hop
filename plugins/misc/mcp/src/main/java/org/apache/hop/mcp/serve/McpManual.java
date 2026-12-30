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
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;

/**
 * The Hop user manual as this plugin ships it: the AsciiDoc pages of the version it was built with,
 * so that an agent reads about the options this installation has, also without a network.
 *
 * <p>A page is served as its text: without the license, the attributes and the images, and with the
 * snippets it includes and the values of the attributes it refers to.
 */
final class McpManual {
  /** The folder of the pages on the class path, see the resources in the pom of this plugin. */
  private static final String ROOT = "/org/apache/hop/mcp/manual/";

  private static final String PAGES = "pages/";
  private static final String NAVIGATION = "nav.adoc";
  private static final String SITE = "antora.yml";
  private static final String EXTENSION = ".adoc";
  private static final int MAX_INCLUDE_DEPTH = 3;

  private static final Pattern PATH = Pattern.compile("[A-Za-z0-9_-][A-Za-z0-9_./-]*\\.adoc");
  private static final Pattern XREF = Pattern.compile("xref:([^\\[#\\s]+\\.adoc)[^\\[]*\\[");
  private static final Pattern INCLUDE = Pattern.compile("include::([^\\[]+)\\[.*]\\s*");
  private static final Pattern IMAGE = Pattern.compile("image::?[^\\s\\[]+\\[[^\\]]*]\\s?");
  private static final Pattern ATTRIBUTE = Pattern.compile(":!?([A-Za-z0-9_-]+)!?:(?:\\s+(.*))?");

  /** A reference to an attribute. An expression such as ${NAME} or #{name} isn't one. */
  private static final Pattern REFERENCE =
      Pattern.compile("(?<![$#])\\{([A-Za-z0-9_][A-Za-z0-9_-]*)}");

  private static final Pattern ANCHOR = Pattern.compile("\\[\\[[^\\]]+]]\\s*");
  private static final Pattern HEADING = Pattern.compile("(={1,6})\\s+(\\S.*)");
  private static final Pattern LISTING = Pattern.compile("-{4,}|\\.{4,}|```.*");

  /** An attribute of all pages in the description of the site, and the version of the manual. */
  private static final Pattern SITE_ATTRIBUTE =
      Pattern.compile("(?m)^(?: {4}([a-z0-9-]+)|version): *'?([^'\\n]*?)'? *$");

  private static final Map<String, String> SITE_ATTRIBUTES = siteAttributes();

  /**
   * A page.
   *
   * @param path the path of the page in the manual, as an xref: in other pages gives it
   * @param title its title
   * @param description what it says it is about, or empty
   * @param text its text
   */
  record Page(String path, String title, String description, String text) {

    /** The titles of its sections, in order. */
    List<String> sections() {
      List<String> sections = new ArrayList<>();
      for (Heading heading : headings(text)) {
        if (heading.level() > 1) {
          sections.add(heading.title());
        }
      }
      return sections;
    }

    /** The text of a section with those inside it, or null when it has no section of that title. */
    String section(String title) {
      List<Heading> headings = headings(text);
      for (int i = 0; i < headings.size(); i++) {
        Heading heading = headings.get(i);
        if (heading.level() == 1 || !heading.title().equalsIgnoreCase(title.trim())) {
          continue;
        }
        int end = text.length();
        for (Heading next : headings.subList(i + 1, headings.size())) {
          if (next.level() <= heading.level()) {
            end = next.start();
            break;
          }
        }
        return text.substring(heading.start(), end).strip();
      }
      return null;
    }

    /** Its text up to the last section that starts within this length. */
    String start(int length) {
      if (text.length() <= length) {
        return text;
      }
      int end = 0;
      for (Heading heading : headings(text)) {
        if (heading.start() <= length) {
          end = heading.start();
        }
      }
      return text.substring(0, end == 0 ? length : end).strip();
    }
  }

  private record Heading(int level, String title, int start) {}

  private McpManual() {}

  /** Whether this plugin was built with the manual. */
  static boolean isAvailable() {
    return McpManual.class.getResource(ROOT + NAVIGATION) != null;
  }

  /**
   * The page at this path, such as {@code pipeline/transforms/filterrows.adoc}, or null when the
   * manual has none there. The path on the web site is taken too.
   */
  static Page page(String path) throws HopException {
    // A plugin gives the path on the web site: with .html, without it, or of a folder
    String wanted = StringUtils.substringBefore(StringUtils.removeStart(path.trim(), "/"), "#");
    if (wanted.endsWith("/")) {
      wanted += "index";
    }
    wanted = StringUtils.removeEnd(StringUtils.removeEnd(wanted, ".html"), EXTENSION) + EXTENSION;
    if (!PATH.matcher(wanted).matches() || wanted.contains("..")) {
      return null;
    }
    String source = read(PAGES + wanted);
    return source == null ? null : parse(wanted, source);
  }

  /**
   * The pages about a text: those with all its words in the title first, then in what they say they
   * are about, then in their text.
   */
  static List<Page> search(String text, int limit) throws HopException {
    List<String> words =
        List.of(text.trim().toLowerCase(Locale.ROOT).split("\\s+")).stream()
            .filter(word -> !word.isEmpty())
            .toList();
    if (words.isEmpty()) {
      return List.of();
    }
    record Found(Page page, int rank, int count) {}
    List<Found> found = new ArrayList<>();
    for (String path : paths()) {
      Page page = page(path);
      if (page == null) {
        continue;
      }
      String body = page.text().toLowerCase(Locale.ROOT);
      int rank =
          holds(page.title(), words)
              ? 0
              : holds(page.description(), words) ? 1 : holds(body, words) ? 2 : 3;
      if (rank < 3) {
        int count = words.stream().mapToInt(word -> StringUtils.countMatches(body, word)).sum();
        found.add(new Found(page, rank, count));
      }
    }
    return found.stream()
        .sorted(Comparator.comparingInt(Found::rank).thenComparing(Found::count, (a, b) -> b - a))
        .limit(limit)
        .map(Found::page)
        .toList();
  }

  /** The pages the navigation of the manual links to, in its order. */
  static Set<String> paths() throws HopException {
    Set<String> paths = new LinkedHashSet<>();
    String navigation = read(NAVIGATION);
    if (navigation != null) {
      Matcher matcher = XREF.matcher(navigation);
      while (matcher.find()) {
        paths.add(StringUtils.removeStart(matcher.group(1), "./"));
      }
    }
    return paths;
  }

  private static boolean holds(String text, List<String> words) {
    String lower = text.toLowerCase(Locale.ROOT);
    return words.stream().allMatch(lower::contains);
  }

  private static Page parse(String path, String source) throws HopException {
    Map<String, String> attributes = new HashMap<>(SITE_ATTRIBUTES);
    String title = "";
    boolean header = true;
    boolean listing = false;
    StringBuilder text = new StringBuilder();
    for (String line : included(path, source, 0)) {
      listing ^= LISTING.matcher(line.strip()).matches();
      Matcher attribute = ATTRIBUTE.matcher(line);
      if (!listing && attribute.matches()) {
        attributes.put(
            attribute.group(1).toLowerCase(Locale.ROOT),
            StringUtils.defaultString(attribute.group(2)).trim());
        continue;
      }
      if (header && ANCHOR.matcher(line).matches()) {
        // One for the whole page: its attributes can come after it
        continue;
      }
      String withoutImages =
          IMAGE.matcher(withValues(line, attributes)).replaceAll("").stripTrailing();
      if (withoutImages.isEmpty() && !line.isBlank()) {
        // It only had an image
        continue;
      }
      Matcher heading = HEADING.matcher(withoutImages);
      if (title.isEmpty() && heading.matches() && heading.group(1).length() == 1) {
        title = heading.group(2).trim();
      }
      if (!withoutImages.isEmpty()) {
        header = false;
      }
      text.append(withoutImages).append('\n');
    }
    String shown = text.toString().replaceAll("\n{3,}", "\n\n").strip();
    if (title.isEmpty()) {
      List<Heading> headings = headings(shown);
      title = headings.isEmpty() ? path : headings.getFirst().title();
    }
    String description = withValues(attributes.getOrDefault("description", ""), attributes);
    return new Page(path, title, description, shown);
  }

  /** A text with the values of the attributes it refers to, such as {java-version}. */
  private static String withValues(String text, Map<String, String> attributes) {
    return REFERENCE
        .matcher(text)
        .replaceAll(
            reference ->
                Matcher.quoteReplacement(
                    attributes.getOrDefault(
                        reference.group(1).toLowerCase(Locale.ROOT), reference.group())));
  }

  /** The attributes that every page can refer to. Without them, a reference stays as it is. */
  private static Map<String, String> siteAttributes() {
    // AsciiDoc itself has these
    Map<String, String> attributes = new HashMap<>(Map.of("nbsp", " ", "sp", " "));
    try {
      Matcher matcher = SITE_ATTRIBUTE.matcher(StringUtils.defaultString(read(SITE)));
      while (matcher.find()) {
        attributes.put(
            matcher.group(1) == null ? "page-component-version" : matcher.group(1),
            matcher.group(2));
      }
    } catch (HopException e) {
      LogChannel.GENERAL.logError("Unable to read the attributes of the user manual", e);
    }
    return attributes;
  }

  /** The lines of a page without comments, and with those of the snippets it includes. */
  private static List<String> included(String path, String source, int depth) throws HopException {
    List<String> lines = new ArrayList<>();
    boolean comment = false;
    for (String line : source.split("\\R")) {
      if (line.strip().equals("////")) {
        comment = !comment;
        continue;
      }
      if (comment || (line.startsWith("//") && !line.startsWith("///"))) {
        continue;
      }
      Matcher include = INCLUDE.matcher(line);
      if (!include.matches()) {
        lines.add(line);
        continue;
      }
      String target = resolve(path, include.group(1));
      String snippet = target == null || depth == MAX_INCLUDE_DEPTH ? null : read(target);
      if (snippet != null) {
        lines.addAll(included(StringUtils.removeStart(target, PAGES), snippet, depth + 1));
      }
    }
    return lines;
  }

  /** Where an include of a page points to, or null when that is outside the manual. */
  private static String resolve(String path, String include) {
    if (include.startsWith("partial$")) {
      return "partials/" + include.substring("partial$".length());
    }
    List<String> parts = new ArrayList<>(List.of(path.split("/")));
    parts.removeLast();
    for (String part : include.split("/")) {
      if (part.equals("..")) {
        if (parts.isEmpty()) {
          return null;
        }
        parts.removeLast();
      } else if (!part.isEmpty() && !part.equals(".")) {
        parts.add(part);
      }
    }
    return PAGES + String.join("/", parts);
  }

  /** The headings of a text. A line of a listing can look like one, so those are left out. */
  private static List<Heading> headings(String text) {
    List<Heading> headings = new ArrayList<>();
    boolean listing = false;
    int start = 0;
    for (String line : text.split("\n", -1)) {
      listing ^= LISTING.matcher(line.strip()).matches();
      Matcher heading = HEADING.matcher(line);
      if (!listing && heading.matches()) {
        headings.add(new Heading(heading.group(1).length(), heading.group(2).trim(), start));
      }
      start += line.length() + 1;
    }
    return headings;
  }

  private static String read(String path) throws HopException {
    try (InputStream in = McpManual.class.getResourceAsStream(ROOT + path)) {
      return in == null ? null : new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new HopException("Error reading '" + path + "' of the user manual", e);
    }
  }
}
