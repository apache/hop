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

package org.apache.hop.beam.pipeline;

import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/**
 * Settings with which a transform can't give the local engine's result on Beam, whatever is fixed
 * in the engine: the transform counts, groups or does something once, and on Beam every worker does
 * that for its own share of the rows. The transform runs on Beam with its other settings.
 *
 * <p>The settings are read from the transform's XML, by plugin id: in an installed Hop the
 * transform's classes come from its own plugin class loader, out of reach of the Beam plugin.
 */
public final class BeamSettingRefusals {

  /** What a refusal says after the transform's name. */
  private static final String PER_WORKER =
      " On Beam every worker runs the transform on its own share of the rows.";

  private interface Check {
    /** Why the transform can't run with its settings, or null. */
    String refusal(Node transform, IVariables variables, boolean hasInput);
  }

  private static final Map<String, Check> CHECKS =
      Map.ofEntries(
          Map.entry("Abort", BeamSettingRefusals::abort),
          Map.entry("PipelineExecutor", BeamSettingRefusals::executorGroups),
          Map.entry("WorkflowExecutor", BeamSettingRefusals::executorGroups),
          Map.entry("DimensionLookup", BeamSettingRefusals::dimensionUpdate),
          Map.entry("CombinationLookup", BeamSettingRefusals::combinationKeysFromTableMax),
          Map.entry("RandomValue", BeamSettingRefusals::randomSeed),
          Map.entry("SnsNotify", BeamSettingRefusals::snsOnce),
          Map.entry("TableOutput", BeamSettingRefusals::truncateWhenRows),
          Map.entry("MongoDbOutput", BeamSettingRefusals::mongoTruncate),
          Map.entry("ExecSql", BeamSettingRefusals::execSqlOnce),
          Map.entry("SSH", BeamSettingRefusals::sshOnce),
          Map.entry("PgVectorUpsert", BeamSettingRefusals::deleteBeforeUpsert),
          Map.entry("VectorStoreUpsert", BeamSettingRefusals::deleteBeforeUpsert),
          Map.entry("TextChunker", BeamSettingRefusals::chunkerDocumentId),
          Map.entry("JsonOutput", BeamSettingRefusals::jsonBlocks),
          Map.entry("ScriptValueMod", BeamSettingRefusals::javascriptEndScript),
          Map.entry("SuperScript", BeamSettingRefusals::scriptEndScript),
          Map.entry("TypeExitExcelWriterTransform", BeamSettingRefusals::excelReuseFile));

  private BeamSettingRefusals() {}

  /** Why Beam can't run the transform with its settings, or null when it can. */
  public static String refusal(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    Check check = CHECKS.get(transformMeta.getTransformPluginId());
    if (check == null) {
      return null;
    }
    Node transform =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    boolean hasInput = !pipelineMeta.findPreviousTransforms(transformMeta).isEmpty();
    String reason = check.refusal(transform, variables, hasInput);
    return reason == null ? null : "Transform '" + transformMeta.getName() + "': " + reason;
  }

  private static String value(Node transform, String tag, IVariables variables) {
    return variables.resolve(XmlHandler.getTagValue(transform, tag));
  }

  private static boolean isSet(Node transform, String tag) {
    return "Y".equalsIgnoreCase(XmlHandler.getTagValue(transform, tag));
  }

  /** True if an element with the tag anywhere under the node has the value. */
  private static boolean anyTagWithValue(Node node, String tag, String value) {
    NodeList children = node.getChildNodes();
    for (int i = 0; i < children.getLength(); i++) {
      Node child = children.item(i);
      if (child.getNodeType() != Node.ELEMENT_NODE) {
        continue;
      }
      if (tag.equals(child.getNodeName()) && value.equals(XmlHandler.getNodeValue(child))) {
        return true;
      }
      if (anyTagWithValue(child, tag, value)) {
        return true;
      }
    }
    return false;
  }

  static String abort(Node transform, IVariables variables, boolean hasInput) {
    if (Const.toInt(value(transform, "row_threshold", variables), 0) <= 0) {
      return null;
    }
    return "Abort with a row threshold is not supported on Beam: every worker would count only its"
        + " own rows, so the pipeline would not abort at the threshold."
        + PER_WORKER;
  }

  static String executorGroups(Node transform, IVariables variables, boolean hasInput) {
    if (Const.toInt(value(transform, "group_size", variables), -1) == 1
        && StringUtils.isEmpty(value(transform, "group_field", variables))
        && StringUtils.isEmpty(value(transform, "group_time", variables))) {
      return null;
    }
    return "An executor that groups rows is not supported on Beam: every worker would group only"
        + " its own rows, and a group that is not full when the input ends would never run."
        + PER_WORKER
        + " Set the number of rows to send to 1, without a group field or time.";
  }

  static String dimensionUpdate(Node transform, IVariables variables, boolean hasInput) {
    if (!isSet(transform, "update")) {
      return null;
    }
    return "Dimension lookup that updates the dimension is not supported on Beam: the versions of a"
        + " key depend on the order of its rows, and workers would insert the same key at once."
        + PER_WORKER
        + " Only look up the dimension on Beam.";
  }

  static String combinationKeysFromTableMax(
      Node transform, IVariables variables, boolean hasInput) {
    // Any other value, or none, makes the transform count up from the table maximum
    if (anyTagWithValue(transform, "creation_method", "autoinc")
        || anyTagWithValue(transform, "creation_method", "sequence")) {
      return null;
    }
    return "Combination lookup/update that creates its keys from the table maximum is not supported"
        + " on Beam: every worker would count up from the same maximum and give out the same keys."
        + PER_WORKER
        + " Create the keys with an auto increment field or a sequence instead.";
  }

  static String randomSeed(Node transform, IVariables variables, boolean hasInput) {
    if (StringUtils.isEmpty(value(transform, "seed", variables))) {
      return null;
    }
    return "Generate random value with a seed is not supported on Beam: every worker would repeat"
        + " the same numbers."
        + PER_WORKER;
  }

  static String snsOnce(Node transform, IVariables variables, boolean hasInput) {
    String notifyPoint = XmlHandler.getTagValue(transform, "notify_point");
    if (notifyPoint != null && notifyPoint.contains("each")) {
      return null;
    }
    return "Amazon SNS notify that sends once with the first row is not supported on Beam: every"
        + " worker would send it."
        + PER_WORKER
        + " Send for each row instead.";
  }

  static String truncateWhenRows(Node transform, IVariables variables, boolean hasInput) {
    if (!isSet(transform, "truncate") || !isSet(transform, "only_when_have_rows")) {
      return null;
    }
    return "Table output that truncates the table only when there are rows is not supported on"
        + " Beam: every worker would truncate on its first row, deleting rows the others already"
        + " wrote."
        + PER_WORKER
        + " Without 'only when there are rows' the table is truncated once, before the rows come.";
  }

  static String mongoTruncate(Node transform, IVariables variables, boolean hasInput) {
    if (!isSet(transform, "truncate")) {
      return null;
    }
    return "MongoDB output that truncates the collection is not supported on Beam: every worker"
        + " would truncate it, deleting documents the others already wrote."
        + PER_WORKER;
  }

  static String execSqlOnce(Node transform, IVariables variables, boolean hasInput) {
    if (!hasInput || isSet(transform, "execute_each_row")) {
      return null;
    }
    return "Execute SQL script that runs once, with an input hop, is not supported on Beam: every"
        + " worker would run it."
        + PER_WORKER
        + " Remove the input hop, or run it for each row.";
  }

  static String sshOnce(Node transform, IVariables variables, boolean hasInput) {
    if (!hasInput || isSet(transform, "dynamicCommandField")) {
      return null;
    }
    return "Run SSH commands with a static command and an input hop is not supported on Beam:"
        + " every worker would run the command."
        + PER_WORKER
        + " Remove the input hop, or take the command from a field.";
  }

  static String deleteBeforeUpsert(Node transform, IVariables variables, boolean hasInput) {
    if (!isSet(transform, "deleteDocumentBeforeUpsert")) {
      return null;
    }
    return "Deleting a document before the upsert is not supported on Beam: the chunks of a"
        + " document can reach several workers, and one would delete the chunks another just"
        + " wrote."
        + PER_WORKER;
  }

  static String chunkerDocumentId(Node transform, IVariables variables, boolean hasInput) {
    if (StringUtils.isNotEmpty(value(transform, "sourceDocumentIdField", variables))) {
      return null;
    }
    return "Text chunker without a source document id field is not supported on Beam: every worker"
        + " would number its documents from the start, so document ids would repeat."
        + PER_WORKER
        + " Set the source document id field.";
  }

  static String jsonBlocks(Node transform, IVariables variables, boolean hasInput) {
    String operation = XmlHandler.getTagValue(transform, "operation_type");
    if ("writetofile".equals(operation)
        || Const.toInt(value(transform, "nrRowsInBloc", variables), 1) == 1) {
      return null;
    }
    return "JSON output that passes on blocks of more than one row is not supported on Beam: every"
        + " worker would make blocks of its own rows, and end them at every bundle."
        + PER_WORKER
        + " Pass on one row per block.";
  }

  static String javascriptEndScript(Node transform, IVariables variables, boolean hasInput) {
    return anyTagWithValue(transform, "jsScript_type", "2") ? endScript("JavaScript") : null;
  }

  static String scriptEndScript(Node transform, IVariables variables, boolean hasInput) {
    return anyTagWithValue(transform, "scriptType", "2") ? endScript("Script") : null;
  }

  private static String endScript(String transformType) {
    return transformType
        + " with an end script is not supported on Beam: a transform on Beam never sees the end of"
        + " its input, so the end script would never run, and every worker would run the start"
        + " script."
        + PER_WORKER;
  }

  static String excelReuseFile(Node transform, IVariables variables, boolean hasInput) {
    // The transform reuses an existing file with any value but this one
    if ("new".equals(XmlHandler.getTagValue(transform, "file", "if_file_exists"))) {
      return null;
    }
    return "Microsoft Excel writer that adds to an existing file is not supported on Beam: every"
        + " worker writes files of its own, with its own names, so the existing file would stay as"
        + " it is."
        + PER_WORKER
        + " If the output file exists, replace it with a new output file.";
  }
}
