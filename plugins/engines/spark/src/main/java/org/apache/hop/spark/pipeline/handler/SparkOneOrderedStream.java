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

package org.apache.hop.spark.pipeline.handler;

import java.util.Objects;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.util.SparkConst;
import org.w3c.dom.Node;

/**
 * Which Hop transforms only give the local engine's results on one ordered stream of all rows, see
 * {@link SparkGenericTransformHandler#needsOneOrderedStream}. The settings are read from the
 * transform's XML: the meta class of an installed transform comes from its own plugin class loader.
 */
final class SparkOneOrderedStream {

  /** Transforms that need one stream with any settings. */
  static final Set<String> ALWAYS =
      Set.of(
          "AnalyticQuery",
          "FieldsChangeSequence",
          // A value from the rows before it, groups of neighbouring rows with the same key
          "RepeatFields",
          "Denormaliser",
          "ReservoirSampling",
          "CombinationLookup",
          "DetectEmptyStream",
          // A tree of all rows, one XML document of all rows
          "ClosureGenerator",
          "XMLJoin",
          // Sorted inputs compared or joined row by row
          "MergeRows",
          "MultiwayMergeJoin",
          // The rows of one record next to each other (and the plugin id of older pipelines), the
          // structure of the stream once
          "Flattener",
          "Flatterner",
          "TransformMetaStructure",
          // Whole-stream transforms whose native handler leaves them to Hop (a setting it can't
          // do, or native transforms switched off in the run configuration), or inside the child
          // pipeline of a mapping: one order, one group, one unique row, one sample, one last row
          // for all rows, not one per partition
          SparkConst.SORT_ROWS_PLUGIN_ID,
          SparkConst.UNIQUE_ROWS_PLUGIN_ID,
          SparkConst.MEMORY_GROUP_BY_PLUGIN_ID,
          SparkConst.GROUP_BY_PLUGIN_ID,
          SparkConst.UNIQUE_ROWS_BY_HASH_SET_PLUGIN_ID,
          SparkConst.SAMPLE_ROWS_PLUGIN_ID,
          SparkConst.DETECT_LAST_ROW_PLUGIN_ID,
          // They combine whole inputs: every partition would only combine its own rows, or give all
          // the rows of an input once more
          SparkConst.APPEND_PLUGIN_ID,
          SparkConst.STREAM_SCHEMA_MERGE_PLUGIN_ID,
          SparkConst.SORTED_MERGE_PLUGIN_ID,
          SparkConst.JOIN_ROWS_PLUGIN_ID,
          // One file, one database file or one import of all rows: every partition would write
          // the same one
          "AccessOutput",
          "VCardOutput",
          "DataSetOutput",
          "Neo4jImport",
          "SurefireReportOutput",
          // Every partition would hand out ids with the same data center and machine id
          "SnowflakeId");

  /**
   * Transforms the engine runs natively that need all rows when Hop's transform runs them: inside
   * the child pipeline of a mapping, which runs on every partition.
   */
  static final Set<String> WHOLE_STREAM_IN_A_CHILD_PIPELINE =
      Set.of(SparkConst.MERGE_JOIN_PLUGIN_ID);

  /** How deep mappings in mappings are looked into. */
  private static final int MAX_MAPPING_DEPTH = 10;

  private SparkOneOrderedStream() {}

  static boolean needed(TransformMeta transformMeta, IVariables variables) throws HopException {
    return needed(transformMeta, variables, 0);
  }

  private static boolean needed(TransformMeta transformMeta, IVariables variables, int depth)
      throws HopException {
    String pluginId = transformMeta.getTransformPluginId();
    if (ALWAYS.contains(pluginId)) {
      return true;
    }
    return switch (Objects.requireNonNullElse(pluginId, "")) {
      // A lookup only reads, an update adds rows
      case "DimensionLookup" -> "Y".equalsIgnoreCase(tag(transformMeta, "update"));
      // Only the last row of the stream, unless it passes all rows
      case "BlockingTransform" -> !"Y".equalsIgnoreCase(tag(transformMeta, "pass_all_rows"));
      // Counts the rows: on every partition up to the threshold would pass
      case "Abort" -> Const.toInt(variables.resolve(tag(transformMeta, "row_threshold")), -1) > 0;
      // A group of rows per execution: only one row per execution works on every partition
      case "PipelineExecutor" -> executorGroupSize(transformMeta, variables, false) != 1;
      case "WorkflowExecutor" -> executorGroupSize(transformMeta, variables, true) != 1;
      case "JsonOutput" -> jsonOutputGivesBlocks(transformMeta, variables);
      case "EnhancedJsonOutput" -> enhancedJsonOutputGroups(transformMeta);
      // One file unless its name holds the transform copy, which is the partition
      case "CubeOutput" -> !"Y".equalsIgnoreCase(fileTag(transformMeta, "include_transform_nr"));
      // Advanced XML output keeps the option to add the transform copy as "split"
      case "AdvancedXMLOutput" -> !"Y".equalsIgnoreCase(fileTag(transformMeta, "split"));
      // Without a document id field the documents are numbered in their order
      case "TextChunker" -> Utils.isEmpty(tag(transformMeta, "sourceDocumentIdField"));
      case SparkConst.ADD_SEQUENCE_PLUGIN_ID -> isCounterSequence(transformMeta);
      case "SimpleMapping", "MultiMapping" -> childPipelineNeedsIt(transformMeta, variables, depth);
      default -> false;
    };
  }

  /**
   * The number of rows the executor hands to one execution, as the transform works it out: -1
   * groups by field or time, 0 or less without either runs once with all rows.
   */
  private static int executorGroupSize(
      TransformMeta transformMeta, IVariables variables, boolean workflowExecutor)
      throws HopException {
    Node node = transformNode(transformMeta);
    String size = XmlHandler.getTagValue(node, "group_size");
    int groupSize = Utils.isEmpty(size) ? -1 : Const.toIntExpanded(variables.resolve(size), -1);
    if (workflowExecutor && groupSize < 0) {
      String field = variables.resolve(XmlHandler.getTagValue(node, "group_field"));
      String time = XmlHandler.getTagValue(node, "group_time");
      int groupTime = Utils.isEmpty(time) ? -1 : Const.toInt(variables.resolve(time), -1);
      if (Utils.isEmpty(field) && groupTime <= 0) {
        // The Workflow executor runs once per row without any grouping
        return 1;
      }
    }
    return groupSize;
  }

  /** JSON output that outputs a value puts several rows in one block, unless a block is a row. */
  private static boolean jsonOutputGivesBlocks(TransformMeta transformMeta, IVariables variables)
      throws HopException {
    Node node = transformNode(transformMeta);
    if (Utils.isEmpty(XmlHandler.getTagValue(node, "operation_type"))
        || "writetofile".equals(XmlHandler.getTagValue(node, "operation_type"))) {
      return false;
    }
    return Const.toInt(variables.resolve(XmlHandler.getTagValue(node, "nrRowsInBloc")), 0) != 1;
  }

  /**
   * Enhanced JSON output collects the rows of a group, with or without key fields, unless it only
   * writes every row to the file as an item of its own.
   */
  private static boolean enhancedJsonOutputGroups(TransformMeta transformMeta) throws HopException {
    Node node = transformNode(transformMeta);
    String operationType = XmlHandler.getTagValue(node, "operation_type");
    boolean writeToFileOnly = Utils.isEmpty(operationType) || "writetofile".equals(operationType);
    Node keyFields = XmlHandler.getSubNode(node, "key_fields");
    boolean hasKeyFields = keyFields != null && XmlHandler.countNodes(keyFields, "key_field") > 0;
    boolean singleItem =
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "use_single_item_per_group"));
    return !writeToFileOnly || hasKeyFields || singleItem;
  }

  /**
   * A mapping runs its child pipeline on every partition: that child pipeline needs all rows when
   * one of its transforms does. A child pipeline that can't be loaded here gets them as well.
   */
  private static boolean childPipelineNeedsIt(
      TransformMeta transformMeta, IVariables variables, int depth) throws HopException {
    ITransformMeta meta = transformMeta.getTransform();
    if (depth >= MAX_MAPPING_DEPTH || !(meta instanceof TransformWithMappingMeta<?, ?> mapping)) {
      return true;
    }
    PipelineMeta parent = transformMeta.getParentPipelineMeta();
    PipelineMeta child;
    try {
      child =
          TransformWithMappingMeta.loadMappingMeta(
              mapping, parent == null ? null : parent.getMetadataProvider(), variables);
    } catch (Exception e) {
      return true;
    }
    if (child == null) {
      return true;
    }
    for (TransformMeta childTransform : child.getTransforms()) {
      if (WHOLE_STREAM_IN_A_CHILD_PIPELINE.contains(childTransform.getTransformPluginId())
          || needed(childTransform, variables, depth + 1)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Add sequence with a counter: the native handler numbers the rows over all partitions, but Hop's
   * transform has a counter per partition. A database sequence hands out the values itself, as
   * {@link SparkAddSequenceHandler#usesDatabase} decides.
   */
  private static boolean isCounterSequence(TransformMeta transformMeta) throws HopException {
    Node node = transformNode(transformMeta);
    return "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "use_counter"))
        && !"Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "use_database"));
  }

  private static Node transformNode(TransformMeta transformMeta) throws HopException {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
  }

  /** A setting of a transform that keeps its file settings in a {@code <file>} element. */
  private static String fileTag(TransformMeta transformMeta, String tag) throws HopException {
    Node file = XmlHandler.getSubNode(transformNode(transformMeta), "file");
    return file == null ? null : XmlHandler.getTagValue(file, tag);
  }

  private static String tag(TransformMeta transformMeta, String tag) throws HopException {
    return XmlHandler.getTagValue(transformNode(transformMeta), tag);
  }
}
