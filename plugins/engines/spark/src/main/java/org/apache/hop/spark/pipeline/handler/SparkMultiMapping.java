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

package org.apache.hop.spark.pipeline.handler;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

/**
 * Multi mapping on the native Spark engine. Its input and output mappings name the transforms of
 * the parent pipeline they read from and write to. On a partition the transform runs in a pipeline
 * of its own, with its main input from an injector and its output to a sink, which have other
 * names: a main input or an output that names a transform reads or writes no rows there. The names
 * are cleared, which means the main input and all outputs, after the engine made sure that there is
 * one main input and one transform the rows go to. Info inputs keep their names: they come from
 * injectors with the names of the info transforms.
 */
public final class SparkMultiMapping {

  public static final String PLUGIN_ID = "MultiMapping";

  private SparkMultiMapping() {}

  /** Why the engine can't run this Multi mapping, or null when it can. */
  public static String refusal(PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    if (pipelineMeta.findPreviousTransforms(transformMeta, false).size() > 1) {
      return "Mapping (multiple inputs/outputs) reads one main input on the native Spark engine."
          + " Put the rows of its main inputs together first, or give the others to an info input.";
    }
    List<TransformMeta> next = pipelineMeta.findNextTransforms(transformMeta);
    TransformErrorMeta errorMeta = transformMeta.getTransformErrorMeta();
    long targets =
        next.stream().filter(t -> errorMeta == null || errorMeta.getTargetTransform() != t).count();
    if (targets > 1 && hasNamedOutput(transformMeta)) {
      return "Mapping (multiple inputs/outputs) sends all its rows to every next transform on the"
          + " native Spark engine: it can't send an output to one transform and another output to"
          + " another. Clear the output transform names, or use one Mapping per output.";
    }
    return null;
  }

  private static boolean hasNamedOutput(TransformMeta transformMeta) throws HopException {
    Node mappings = mappings(document(transformMeta.getTransform().getXml()));
    Node outputs = mappings == null ? null : XmlHandler.getSubNode(mappings, "output");
    if (outputs == null) {
      return false;
    }
    for (Node mapping : XmlHandler.getNodes(outputs, "mapping")) {
      if (!Utils.isEmpty(XmlHandler.getTagValue(mapping, "output_transform"))) {
        return true;
      }
    }
    return false;
  }

  /**
   * The XML of a transform (in a transform tag) for the partitions. For a Multi mapping the names
   * of the main input and of the outputs are cleared.
   */
  public static String transformXml(TransformMeta transformMeta) throws HopException {
    String xml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + transformMeta.getTransform().getXml()
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    return PLUGIN_ID.equals(transformMeta.getTransformPluginId()) ? forPartitions(xml) : xml;
  }

  /**
   * The transform's XML (in a transform tag) for the partitions: the names of the main input and of
   * the outputs cleared.
   */
  static String forPartitions(String transformXml) throws HopException {
    Document document = document(transformXml);
    Node mappings = mappings(document);
    if (mappings == null) {
      return transformXml;
    }
    boolean changed = false;
    Node inputs = XmlHandler.getSubNode(mappings, "input");
    if (inputs != null) {
      for (Node mapping : XmlHandler.getNodes(inputs, "mapping")) {
        // An info input (not the main path, with a name) keeps its name
        if ("Y".equalsIgnoreCase(XmlHandler.getTagValue(mapping, "main_path"))) {
          changed |= clear(mapping, "input_transform");
        }
      }
    }
    Node outputs = XmlHandler.getSubNode(mappings, "output");
    if (outputs != null) {
      for (Node mapping : XmlHandler.getNodes(outputs, "mapping")) {
        changed |= clear(mapping, "output_transform");
      }
    }
    if (!changed) {
      return transformXml;
    }
    return XmlHandler.formatNode(XmlHandler.getSubNode(document, TransformMeta.XML_TAG));
  }

  private static boolean clear(Node mapping, String tag) {
    Node node = XmlHandler.getSubNode(mapping, tag);
    if (node == null || Utils.isEmpty(node.getTextContent())) {
      return false;
    }
    node.setTextContent("");
    return true;
  }

  private static Document document(String xml) throws HopException {
    String wrapped =
        xml.contains("<" + TransformMeta.XML_TAG + ">")
            ? xml
            : XmlHandler.openTag(TransformMeta.XML_TAG)
                + xml
                + XmlHandler.closeTag(TransformMeta.XML_TAG);
    return XmlHandler.loadXmlString(wrapped);
  }

  private static Node mappings(Document document) {
    Node transform = XmlHandler.getSubNode(document, TransformMeta.XML_TAG);
    return transform == null ? null : XmlHandler.getSubNode(transform, "mappings");
  }
}
