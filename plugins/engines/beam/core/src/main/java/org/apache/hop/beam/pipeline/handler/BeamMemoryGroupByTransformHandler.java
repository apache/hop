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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.shared.AggregationType;
import org.apache.hop.beam.core.transform.GroupByTransform;
import org.apache.hop.beam.engines.IBeamPipelineEngineRunConfiguration;
import org.apache.hop.beam.pipeline.IBeamPipelineTransformHandler;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.w3c.dom.Node;

public class BeamMemoryGroupByTransformHandler extends BeamBaseTransformHandler
    implements IBeamPipelineTransformHandler {

  private final BeamGenericTransformHandler genericHandler = new BeamGenericTransformHandler();

  /**
   * Beam aggregates the rows itself when it knows every aggregation. With another one, such as a
   * distinct count or a median, Beam only groups the rows and Hop's Memory group by does the rest.
   */
  public boolean runsNatively(TransformMeta transformMeta) throws HopException {
    Node fields = XmlHandler.getSubNode(getTransformXmlNode(transformMeta), "fields");
    if (fields == null) {
      return true;
    }
    for (Node field : XmlHandler.getNodes(fields, "field")) {
      if (!AggregationType.isSupported(XmlHandler.getTagValue(field, "type"))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean isInput() {
    return false;
  }

  @Override
  public boolean isOutput() {
    return false;
  }

  @Override
  public void handleTransform(
      ILogChannel log,
      IVariables variables,
      String runConfigurationName,
      IBeamPipelineEngineRunConfiguration runConfiguration,
      String dataSamplersJson,
      IHopMetadataProvider metadataProvider,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      Map<String, PCollection<HopRow>> transformCollectionMap,
      Pipeline pipeline,
      IRowMeta rowMeta,
      List<TransformMeta> previousTransforms,
      PCollection<HopRow> input,
      String parentLogChannelId)
      throws HopException {

    if (!runsNatively(transformMeta)) {
      genericHandler.handleTransform(
          log,
          variables,
          runConfigurationName,
          runConfiguration,
          dataSamplersJson,
          metadataProvider,
          pipelineMeta,
          transformMeta,
          transformCollectionMap,
          pipeline,
          rowMeta,
          previousTransforms,
          input,
          parentLogChannelId);
      return;
    }

    // Don't simply cast but serialize/de-serialize the metadata to prevent classloader exceptions
    //
    MemoryGroupByMeta meta = new MemoryGroupByMeta();
    loadTransformMetadata(meta, transformMeta, metadataProvider, pipelineMeta);

    String[] subjectFields = new String[meta.getAggregates().size()];
    String[] aggregateCodes = new String[meta.getAggregates().size()];

    for (int i = 0; i < meta.getAggregates().size(); i++) {
      GAggregate aggregate = meta.getAggregates().get(i);

      aggregateCodes[i] = aggregate.getType().getCode();
      subjectFields[i] = aggregate.getSubject();
    }

    List<String> groups = new ArrayList<>();
    meta.getGroups().forEach(group -> groups.add(group.getField()));

    PTransform<PCollection<HopRow>, PCollection<HopRow>> groupByTransform =
        new GroupByTransform(
            transformMeta.getName(),
            JsonRowMeta.toJson(rowMeta), // The io row
            groups.toArray(new String[0]),
            subjectFields,
            aggregateCodes,
            new String[] {},
            meta.isAlwaysGivingBackOneRow());

    // Apply the transform to the previous io transform PCollection(s)
    //
    PCollection<HopRow> transformPCollection =
        input.apply(transformMeta.getName(), groupByTransform);

    // Save this in the map
    //
    transformCollectionMap.put(transformMeta.getName(), transformPCollection);
    log.logBasic(
        "Handled Group By (TRANSFORM) : "
            + transformMeta.getName()
            + ", gets data from "
            + previousTransforms.size()
            + " previous transform(s)");
  }
}
