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

package org.apache.hop.beam.pipeline.handler;

import java.util.Map;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.transform.TransformFn;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Node;

/**
 * The readers that take their source from an input field: a file name, a document, a folder, a
 * query per row. They write several rows per input row, one per call, or read every file name
 * before they open the first file. Row by row, as Beam runs other transforms, such a reader falls
 * behind its input, and the rows it still owes at the end of the last bundle are lost; a reader
 * that reads ahead takes the empty queue between two rows for the end of its input.
 *
 * <p>Beam runs such a reader once per bundle instead: it reads the rows of the bundle one by one,
 * so that the rows it writes keep the timestamp and window of their input row, and at the end of
 * the bundle it sees the end of its input and writes everything it still owes. A reader that reads
 * ahead gets all rows of the bundle at its end. A reader that numbers or limits its rows runs on
 * the whole stream, so that it counts all rows once, as the local engine does. A stream (an
 * unbounded input) never ends: there such a reader runs once per bundle, and numbers and limits the
 * rows of each bundle.
 *
 * <p>The settings are read from the transform XML: the meta class of an installed transform comes
 * from its own plugin class loader, so the Beam plugin cannot cast it.
 */
public final class BeamFieldFedReaders {

  /** How Beam runs a transform. */
  public enum Mode {
    /** Row by row, as every other transform. */
    ROW_BY_ROW,
    /** Once per bundle: all rows of the bundle, then the end of the input. */
    PER_BUNDLE,
    /** Once, on all rows of its input. */
    WHOLE_STREAM
  }

  /**
   * @param fedByField whether the reader takes its source from an input field
   * @param countsRows whether it numbers or limits the rows it writes
   * @param readsAhead whether it reads all its input rows before it writes a row
   */
  private record Reader(
      Predicate<Node> fedByField, Predicate<Node> countsRows, boolean readsAhead) {
    Reader(Predicate<Node> fedByField, Predicate<Node> countsRows) {
      this(fedByField, countsRows, false);
    }
  }

  private static final Predicate<Node> ROW_NUMBER_OR_LIMIT =
      node -> yes(node, "rownum") || positive(node, "limit");

  private static final Map<String, Reader> READERS =
      Map.ofEntries(
          Map.entry("getXMLData", new Reader(node -> yes(node, "IsInFields"), ROW_NUMBER_OR_LIMIT)),
          Map.entry("JsonInput", new Reader(node -> yes(node, "IsInFields"), ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "JsonNormalizeInput",
              new Reader(node -> yes(node, "IsInFields"), ROW_NUMBER_OR_LIMIT)),
          Map.entry("YamlInput", new Reader(node -> yes(node, "IsInFields"), ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "LoadFileInput", new Reader(node -> yes(node, "IsInFields"), ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "PropertyInput", new Reader(node -> yes(node, "filefield"), ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "GetFileNames", new Reader(node -> yes(node, "filefield"), ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "GetSubFolders",
              new Reader(node -> yes(node, "foldername_dynamic"), ROW_NUMBER_OR_LIMIT)),
          Map.entry("GetFilesRowsCount", new Reader(node -> yes(node, "filefield"), node -> false)),
          Map.entry(
              "LDAPInput",
              new Reader(
                  node -> yes(node, "dynamicsearch") || yes(node, "dynamicfilter"),
                  ROW_NUMBER_OR_LIMIT)),
          Map.entry(
              "TextFileInput2",
              new Reader(node -> yes(node, "accept_filenames"), ROW_NUMBER_OR_LIMIT, true)),
          Map.entry(
              "ExcelInput",
              new Reader(
                  node -> yes(node, "accept_filenames"),
                  node -> set(node, "rownumfield") || positive(node, "limit"),
                  true)),
          Map.entry("VCardInput", new Reader(node -> yes(node, "accept_filenames"), node -> false)),
          Map.entry(
              "XMLInputStream",
              new Reader(
                  node -> yes(node, "sourceFromInput"),
                  node -> yes(node, "includeRowNumberField") || positive(node, "rowLimit"))),
          Map.entry(
              "CubeInput",
              new Reader(node -> yes(node, "filename_in_field"), node -> positive(node, "limit"))),
          Map.entry(
              "MailInput",
              new Reader(
                  node -> yes(node, "usedynamicfolder"), node -> positive(node, "rowlimit"))),
          Map.entry(
              "Tika",
              new Reader(
                  node -> yes(node, "file-in-field"),
                  node -> set(node, "include-row-number-field") || positive(node, "row-limit"))),
          Map.entry(
              "CassandraInput",
              new Reader(node -> yes(node, "execute_for_each_row"), node -> false)),
          Map.entry(
              "MongoDbInput", new Reader(node -> yes(node, "execute_for_each_row"), node -> false)),
          Map.entry(
              "ExecuteTests",
              new Reader(node -> set(node, "test_name_input_field"), node -> false, true)));

  private static final Pattern ACCEPT_TRANSFORM_NAME =
      Pattern.compile("(<accept_transform_name>)[^<]+(</accept_transform_name>)");

  private BeamFieldFedReaders() {}

  /**
   * How Beam runs a transform that has an input.
   *
   * @param transformMeta the transform
   * @return {@link Mode#PER_BUNDLE} or {@link Mode#WHOLE_STREAM} for a reader fed by a field,
   *     {@link Mode#ROW_BY_ROW} for every other transform
   * @throws HopException when the transform XML cannot be read
   */
  public static Mode mode(TransformMeta transformMeta) throws HopException {
    return mode(transformMeta, true);
  }

  /**
   * How Beam runs a transform that has an input.
   *
   * @param transformMeta the transform
   * @param bounded false when the input is a stream (unbounded), which has no whole stream
   * @return {@link Mode#PER_BUNDLE} or {@link Mode#WHOLE_STREAM} for a reader fed by a field,
   *     {@link Mode#ROW_BY_ROW} for every other transform
   * @throws HopException when the transform XML cannot be read
   */
  public static Mode mode(TransformMeta transformMeta, boolean bounded) throws HopException {
    if (!READERS.containsKey(transformMeta.getTransformPluginId())) {
      return Mode.ROW_BY_ROW;
    }
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    return mode(transformMeta.getTransformPluginId(), node, bounded);
  }

  /**
   * How Beam runs a transform that has an input.
   *
   * @param pluginId the plugin id of the transform
   * @param node the transform XML
   * @return the mode
   */
  static Mode mode(String pluginId, Node node) {
    return mode(pluginId, node, true);
  }

  /**
   * How Beam runs a transform that has an input.
   *
   * @param pluginId the plugin id of the transform
   * @param node the transform XML
   * @param bounded false when the input is a stream (unbounded), which has no whole stream
   * @return the mode
   */
  static Mode mode(String pluginId, Node node, boolean bounded) {
    Reader reader = READERS.get(pluginId);
    if (reader == null || !reader.fedByField().test(node)) {
      return Mode.ROW_BY_ROW;
    }
    return bounded && reader.countsRows().test(node) ? Mode.WHOLE_STREAM : Mode.PER_BUNDLE;
  }

  /**
   * Whether a reader fed by a field reads all its input rows before it writes a row: Text file
   * input and Excel input read every file name before they open the first file, Execute unit tests
   * reads every test name. Fed row by row, it would take the empty queue after the first rows for
   * the end of its input.
   *
   * @param transformMeta the transform
   * @return true for a reader fed by a field that reads ahead
   * @throws HopException when the transform XML cannot be read
   */
  public static boolean readsAhead(TransformMeta transformMeta) throws HopException {
    Reader reader = READERS.get(transformMeta.getTransformPluginId());
    if (reader == null || !reader.readsAhead()) {
      return false;
    }
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    return readsAhead(transformMeta.getTransformPluginId(), node);
  }

  /**
   * @param pluginId the plugin id of the transform
   * @param node the transform XML
   * @return true for a reader fed by a field that reads ahead
   */
  static boolean readsAhead(String pluginId, Node node) {
    Reader reader = READERS.get(pluginId);
    return reader != null && reader.readsAhead() && reader.fedByField().test(node);
  }

  /**
   * Text file input and Excel input look up the transform they accept file names from by its name.
   * On Beam a transform reads its input rows from an injector, so they have to look for that one.
   *
   * @param transformXml the XML of a transform that has an input
   * @return the XML with the injector as the transform to accept file names from
   */
  static String acceptFromInjector(String transformXml) {
    return ACCEPT_TRANSFORM_NAME
        .matcher(transformXml)
        .replaceAll("$1" + TransformFn.INJECTOR_TRANSFORM_NAME + "$2");
  }

  private static boolean yes(Node node, String tag) {
    return "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, tag));
  }

  private static boolean set(Node node, String tag) {
    return StringUtils.isNotBlank(XmlHandler.getTagValue(node, tag));
  }

  /** A number above zero, or a variable that may give one. */
  private static boolean positive(Node node, String tag) {
    String value = StringUtils.trim(XmlHandler.getTagValue(node, tag));
    if (StringUtils.isEmpty(value)) {
      return false;
    }
    try {
      return Long.parseLong(value) > 0;
    } catch (NumberFormatException e) {
      return true;
    }
  }
}
