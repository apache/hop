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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.xml.XmlFormatter;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineMeta;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.Text;

/**
 * Compares two pipelines, or two workflows: the transforms or actions and the hops that only one of
 * them has, those with another name, and how the others and the rest of the files differ. Where
 * something is on the canvas doesn't count, nor who saved a file, when and with which version.
 */
final class McpFileComparison {
  /** How many characters of diffs are given when all of two files is compared. */
  static final int MAX_DIFFS = 50_000;

  private static final String NAME = "name";
  private static final String FROM = "from";
  private static final String TO = "to";
  private static final String CHANGED = "changed";

  /** What a file says about who saved it. */
  private static final List<String> SAVED =
      List.of(
          "created_user",
          "created_date",
          "created_hop_version",
          "modified_user",
          "modified_date",
          "modified_hop_version");

  /** Where a transform, an action or a note is, and how large a note is. */
  private static final List<String> PLACE = List.of("xloc", "yloc", "width", "height");

  /** The name of a transform or action: the first name in its XML. */
  private static final Pattern NAME_ELEMENT = Pattern.compile("<name>[^<]*</name>");

  /**
   * A transform or action.
   *
   * @param pluginId its type
   * @param xml its settings, with those of the error handling of a transform
   */
  private record Part(String pluginId, String xml) {}

  /**
   * A pipeline or workflow, taken apart.
   *
   * @param kind what its parts are called: transforms or actions
   * @param parts its transforms or actions, by name
   * @param hops its hops: from, to, enabled and what else there is to a hop
   * @param rest the XML of the rest, such as its parameters and notes
   */
  private record Definition(
      String kind, Map<String, Part> parts, Set<Map<String, Object>> hops, String rest) {}

  private final McpRedactor redactor;

  McpFileComparison(McpRedactor redactor) {
    this.redactor = redactor;
  }

  /**
   * What differs between two files: nothing when the result is empty.
   *
   * @param xml the XML of a pipeline or workflow, as Hop saves it
   * @param otherXml the XML of another one of the same kind
   */
  Map<String, Object> compare(String xml, String otherXml) throws HopException {
    Definition file = read(xml);
    Definition other = read(otherXml);
    Map<String, String> renamed = renamed(file, other);

    List<Map<String, Object>> onlyHops = new ArrayList<>();
    Set<Map<String, Object>> hops = new LinkedHashSet<>();
    for (Map<String, Object> hop : file.hops()) {
      Map<String, Object> there = new LinkedHashMap<>(hop);
      there.computeIfPresent(FROM, (key, name) -> renamed.getOrDefault(name, (String) name));
      there.computeIfPresent(TO, (key, name) -> renamed.getOrDefault(name, (String) name));
      hops.add(there);
      if (!other.hops().contains(there)) {
        onlyHops.add(hop);
      }
    }
    List<Map<String, Object>> onlyOtherHops =
        other.hops().stream().filter(hop -> !hops.contains(hop)).toList();

    Map<String, Object> result = new LinkedHashMap<>();
    putOnly(result, "onlyInPath", file, other, renamed.keySet(), onlyHops);
    putOnly(result, "onlyInOtherPath", other, file, renamed.values(), onlyOtherHops);
    if (!renamed.isEmpty()) {
      List<Map<String, Object>> names = new ArrayList<>();
      renamed.forEach(
          (name, otherName) -> {
            Map<String, Object> part = new LinkedHashMap<>();
            part.put(NAME, name);
            part.put("otherName", otherName);
            names.add(part);
          });
      result.put("renamed", names);
    }
    int left = MAX_DIFFS;
    if (!file.rest().equals(other.rest())) {
      String diff = diff(file.rest(), other.rest());
      left -= diff.length();
      result.put("settings", left < 0 ? diff.substring(0, MAX_DIFFS) + " [cut off]" : diff);
    }
    putChanged(result, file, other, left);
    return result;
  }

  /**
   * How a transform or action that both files have differs.
   *
   * @param name its name
   */
  Map<String, Object> compare(String xml, String otherXml, String name) throws HopException {
    Definition file = read(xml);
    Definition other = read(otherXml);
    Part part = find(file, name);
    Part there = find(other, name);
    if (part == null || there == null) {
      throw new IllegalArgumentException(
          "Not both files have '"
              + name
              + "' among their "
              + file.kind()
              + ". 'path' has: "
              + String.join(", ", file.parts().keySet())
              + ". 'otherPath' has: "
              + String.join(", ", other.parts().keySet()));
    }
    return part.equals(there)
        ? Map.of()
        : Map.of(CHANGED, List.of(changed(name, there, diff(part.xml(), there.xml()))));
  }

  /** A transform or action by its name, which Hop finds in any case. */
  private static Part find(Definition file, String name) {
    return file.parts().entrySet().stream()
        .filter(part -> name.equalsIgnoreCase(part.getKey()))
        .map(Map.Entry::getValue)
        .findFirst()
        .orElse(null);
  }

  /**
   * The transforms or actions that differ, each with its diff if that still fits.
   *
   * @param left how many characters of diffs there is room for
   */
  private void putChanged(Map<String, Object> result, Definition file, Definition other, int left) {
    List<Map<String, Object>> changes = new ArrayList<>();
    boolean leftOut = false;
    for (Map.Entry<String, Part> part : file.parts().entrySet()) {
      Part there = other.parts().get(part.getKey());
      if (there != null && !there.equals(part.getValue())) {
        String diff = diff(part.getValue().xml(), there.xml());
        if (diff.length() <= left) {
          left -= diff.length();
        } else {
          diff = null;
          leftOut = true;
        }
        changes.add(changed(part.getKey(), there, diff));
      }
    }
    if (!changes.isEmpty()) {
      result.put(CHANGED, changes);
    }
    if (leftOut) {
      result.put(
          "note",
          "The diffs are too long to give them all: give 'name' for one of the "
              + file.kind()
              + " that has none here");
    }
  }

  private static Map<String, Object> changed(String name, Part part, String diff) {
    Map<String, Object> change = named(name, part);
    if (diff != null) {
      change.put("diff", diff);
    }
    return change;
  }

  private static Map<String, Object> named(String name, Part part) {
    Map<String, Object> named = new LinkedHashMap<>();
    named.put(NAME, name);
    named.put("pluginId", part.pluginId());
    return named;
  }

  /** What only one of the files has. */
  private static void putOnly(
      Map<String, Object> result,
      String key,
      Definition file,
      Definition other,
      Collection<String> renamed,
      List<Map<String, Object>> hops) {
    List<Map<String, Object>> parts = new ArrayList<>();
    file.parts()
        .forEach(
            (name, part) -> {
              if (!other.parts().containsKey(name) && !renamed.contains(name)) {
                parts.add(named(name, part));
              }
            });
    Map<String, Object> only = new LinkedHashMap<>();
    if (!parts.isEmpty()) {
      only.put(file.kind(), parts);
    }
    if (!hops.isEmpty()) {
      only.put("hops", hops);
    }
    if (!only.isEmpty()) {
      result.put(key, only);
    }
  }

  /**
   * The parts with the same settings under another name: what they are called in the other file.
   */
  private static Map<String, String> renamed(Definition file, Definition other) {
    Map<String, Deque<String>> candidates = new HashMap<>();
    other
        .parts()
        .forEach(
            (name, part) -> {
              if (!file.parts().containsKey(name)) {
                candidates.computeIfAbsent(nameless(part), key -> new ArrayDeque<>()).add(name);
              }
            });
    Map<String, String> renamed = new LinkedHashMap<>();
    file.parts()
        .forEach(
            (name, part) -> {
              Deque<String> same = candidates.get(nameless(part));
              if (!other.parts().containsKey(name) && same != null && !same.isEmpty()) {
                renamed.put(name, same.remove());
              }
            });
    return renamed;
  }

  private static String nameless(Part part) {
    return NAME_ELEMENT.matcher(part.xml()).replaceFirst("");
  }

  /** A unified diff, without the lines that name the files. */
  private String diff(String before, String after) {
    String diff = McpProposeTools.diff("", false, before, after);
    return redactor.redactDiff(diff.substring(diff.indexOf("@@")));
  }

  private Definition read(String xml) throws HopException {
    Element root = XmlHandler.loadXmlString(xml).getDocumentElement();
    boolean pipeline = PipelineMeta.XML_TAG.equals(root.getTagName());
    Node info = pipeline ? XmlHandler.getSubNode(root, "info") : root;
    SAVED.forEach(tag -> take(info, tag));
    if (XmlHandler.getTagBoolean(info, "name_sync_with_filename")) {
      // The name of the file
      take(info, NAME);
    }
    for (Node note : XmlHandler.getNodes(XmlHandler.getSubNode(root, "notepads"), "notepad")) {
      PLACE.forEach(tag -> take(note, tag));
    }

    Map<String, Part> parts = new LinkedHashMap<>();
    Node owner = pipeline ? root : XmlHandler.getSubNode(root, "actions");
    for (Node part : take(owner, pipeline ? "transform" : "action")) {
      Node place = pipeline ? XmlHandler.getSubNode(part, "GUI") : part;
      PLACE.subList(0, 2).forEach(tag -> take(place, tag));
      parts.put(text(part, NAME), new Part(text(part, "type"), xml(part)));
    }
    for (Node error : take(XmlHandler.getSubNode(root, "transform_error_handling"), "error")) {
      String source = text(error, "source_transform");
      take(error, "source_transform");
      Part part = parts.get(source);
      if (part != null) {
        parts.put(source, new Part(part.pluginId(), part.xml() + "\n" + xml(error)));
      }
    }

    Set<Map<String, Object>> hops = new LinkedHashSet<>();
    for (Node hop : take(XmlHandler.getSubNode(root, pipeline ? "order" : "hops"), "hop")) {
      Map<String, Object> settings = new LinkedHashMap<>();
      for (Node child = hop.getFirstChild(); child != null; child = child.getNextSibling()) {
        if (child instanceof Element element) {
          String tag = element.getTagName();
          String text = element.getTextContent();
          boolean end = FROM.equals(tag) || TO.equals(tag);
          settings.put(tag, end ? text : "Y".equals(text));
        }
      }
      hops.add(settings);
    }
    takeEmpty(info);
    return new Definition(pipeline ? "transforms" : "actions", parts, hops, xml(root));
  }

  /** Take the elements with a tag out of the one they are in. */
  private static List<Node> take(Node owner, String tag) {
    List<Node> taken = XmlHandler.getNodes(owner, tag);
    taken.forEach(node -> remove(owner, node));
    return taken;
  }

  /**
   * Take the empty settings out of an element and out of the elements in it: to Hop, they are the
   * same as those left out. The items of a list stay, such as an empty value in a row, whose place
   * counts: they have the same tag, or there is only one.
   */
  private static void takeEmpty(Node owner) {
    Map<String, List<Element>> children = new LinkedHashMap<>();
    for (Node child = owner.getFirstChild(); child != null; child = child.getNextSibling()) {
      if (child instanceof Element element) {
        takeEmpty(element);
        children.computeIfAbsent(element.getTagName(), tag -> new ArrayList<>()).add(element);
      }
    }
    if (children.size() > 1) {
      for (List<Element> sameTag : children.values()) {
        Element setting = sameTag.get(0);
        if (sameTag.size() == 1 && !setting.hasAttributes() && !setting.hasChildNodes()) {
          remove(owner, setting);
        }
      }
    }
  }

  /** Remove an element, with the white space after it. */
  private static void remove(Node owner, Node node) {
    if (node.getNextSibling() instanceof Text text && text.getData().isBlank()) {
      owner.removeChild(text);
    }
    owner.removeChild(node);
  }

  private static String text(Node node, String tag) {
    return StringUtils.defaultString(XmlHandler.getTagValue(node, tag));
  }

  /** The XML of an element, with its encoded passwords encoded so that the same ones are equal. */
  private String xml(Node node) throws HopException {
    takeEmpty(node);
    return redactor.comparable(XmlFormatter.format(XmlHandler.formatNode(node)));
  }
}
