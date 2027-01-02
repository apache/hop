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

package org.apache.hop.beam.pipeline.handler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Node;

/**
 * The transforms that need the rows of a key next to each other, as sorted rows arrive on the local
 * engine: Group by with group fields, Unique rows, Row denormaliser, Enhanced JSON output with key
 * fields, and Memory group by with an aggregation Beam has no native version of. Row by row on Beam
 * each worker would see a key in several places and end a group for every piece. Beam groups their
 * rows on the key fields first, and the transform then reads the rows of a key one after the other.
 *
 * <p>The settings are read from the transform XML: the meta class of an installed transform comes
 * from its own plugin class loader, so the Beam plugin cannot cast it.
 */
public final class BeamKeyedTransforms {

  public static final String UNIQUE_ROWS_PLUGIN_ID = "Unique";
  public static final String DENORMALISER_PLUGIN_ID = "Denormaliser";
  public static final String ENHANCED_JSON_OUTPUT_PLUGIN_ID = "EnhancedJsonOutput";
  public static final String UNIQUE_ROWS_BY_HASH_SET_PLUGIN_ID = "UniqueRowsByHashSet";

  private static final Set<String> PLUGIN_IDS =
      Set.of(
          BeamGenericTransformHandler.GROUP_BY_PLUGIN_ID,
          BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID,
          UNIQUE_ROWS_PLUGIN_ID,
          DENORMALISER_PLUGIN_ID,
          ENHANCED_JSON_OUTPUT_PLUGIN_ID);

  /**
   * The key of a transform.
   *
   * @param fields the fields the rows are grouped on; none puts every row in one group
   * @param caseInsensitiveFields the fields the transform compares without case
   */
  public record Key(List<String> fields, List<String> caseInsensitiveFields) {}

  private BeamKeyedTransforms() {}

  /**
   * The key Beam groups the rows of a transform on.
   *
   * @param transformMeta the transform
   * @param inputRowMeta the layout of the rows the transform reads
   * @return the key, or null when the transform does not need its rows grouped on a key
   * @throws HopException when the transform XML cannot be read
   */
  public static Key key(TransformMeta transformMeta, IRowMeta inputRowMeta) throws HopException {
    String pluginId = transformMeta.getTransformPluginId();
    if (!PLUGIN_IDS.contains(pluginId)) {
      return null;
    }
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    return key(pluginId, node, inputRowMeta);
  }

  /**
   * The fields of a transform that has to see all the rows with the same values in them, but not
   * next to each other: Unique rows (HashSet) remembers the keys it saw. Beam spreads groups of
   * such rows over its workers, see {@code TransformRowGroupsFn}.
   *
   * @param transformMeta the transform
   * @param inputRowMeta the layout of the rows the transform reads
   * @return the fields, or null for any other transform
   * @throws HopException when the transform XML cannot be read
   */
  public static List<String> rowGroupFields(TransformMeta transformMeta, IRowMeta inputRowMeta)
      throws HopException {
    if (!UNIQUE_ROWS_BY_HASH_SET_PLUGIN_ID.equals(transformMeta.getTransformPluginId())) {
      return null;
    }
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    List<String> fields = names(node, "fields", "field", "name");
    // Without compare fields it compares every field
    return fields.isEmpty() ? Arrays.asList(inputRowMeta.getFieldNames()) : fields;
  }

  static Key key(String pluginId, Node node, IRowMeta inputRowMeta) {
    switch (pluginId) {
      case BeamGenericTransformHandler.GROUP_BY_PLUGIN_ID,
          BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID -> {
        // Without group fields Group by runs on the whole stream
        List<String> fields = names(node, "group", "field", "name");
        return fields.isEmpty() ? null : new Key(fields, List.of());
      }
      case UNIQUE_ROWS_PLUGIN_ID -> {
        List<String> fields = new ArrayList<>();
        List<String> caseInsensitive = new ArrayList<>();
        Node fieldsNode = XmlHandler.getSubNode(node, "fields");
        for (Node field : XmlHandler.getNodes(fieldsNode, "field")) {
          String name = XmlHandler.getTagValue(field, "name");
          if (StringUtils.isNotEmpty(name)) {
            fields.add(name);
            if ("Y".equalsIgnoreCase(XmlHandler.getTagValue(field, "case_insensitive"))) {
              caseInsensitive.add(name);
            }
          }
        }
        // Without compare fields Unique rows compares every field
        if (fields.isEmpty()) {
          fields.addAll(Arrays.asList(inputRowMeta.getFieldNames()));
        }
        return new Key(fields, caseInsensitive);
      }
      case DENORMALISER_PLUGIN_ID -> {
        // Without group fields all rows are one group
        return new Key(names(node, "group", "field", "name"), List.of());
      }
      case ENHANCED_JSON_OUTPUT_PLUGIN_ID -> {
        // The rows of a group make one JSON item. Without key fields every row is an item, or all
        // rows are: see BeamGenericTransformHandler#needsWholeStream
        List<String> fields = names(node, "key_fields", "key_field", "key_field_name");
        return fields.isEmpty() ? null : new Key(fields, List.of());
      }
      default -> {
        return null;
      }
    }
  }

  private static List<String> names(Node node, String groupTag, String fieldTag, String nameTag) {
    List<String> names = new ArrayList<>();
    Node group = XmlHandler.getSubNode(node, groupTag);
    if (group == null) {
      return names;
    }
    for (Node field : XmlHandler.getNodes(group, fieldTag)) {
      String name = XmlHandler.getTagValue(field, nameTag);
      if (StringUtils.isNotEmpty(name)) {
        names.add(name);
      }
    }
    return names;
  }
}
