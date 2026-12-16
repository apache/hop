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

package org.apache.hop.pipeline.transforms.xml.getxmldata;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.TrimWitness;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.pipeline.transforms.xml.RowTransformCollector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/** The trim type of a Get data from XML field trims the characters Hop trims. Issue #2836. */
@ExtendWith(RestoreHopEnvironmentExtension.class)
class GetXmlDataTrimTest {

  private static final TrimWitness WITNESS = TrimWitness.XML;

  @BeforeEach
  void init() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void trimsEachFieldByItsTrimType() throws Exception {
    String[] trimTypes = {"none", "left", "right", "both", "Both", "unknown"};

    Object[] row = readValue(WITNESS.value(), trimTypes);

    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE), row[1]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_LEFT), row[2]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_RIGHT), row[3]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_BOTH), row[4]);
    // The transform compares the codes as they are: a code in another case is not a trim type.
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE), row[5]);
    assertEquals(WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE), row[6]);
  }

  /** Reads element V of the XML in field "xml" once per trim type, in fields f0, f1, ... */
  private static Object[] readValue(String value, String[] trimTypes) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("getxmldata-trim");
    PluginRegistry registry = PluginRegistry.getInstance();

    InjectorMeta injectorMeta = new InjectorMeta();
    TransformMeta injector =
        new TransformMeta(
            registry.getPluginId(TransformPluginType.class, injectorMeta),
            "injector",
            injectorMeta);
    pipelineMeta.addTransform(injector);

    List<GetXmlDataField> fields = new ArrayList<>();
    for (int i = 0; i < trimTypes.length; i++) {
      GetXmlDataField field = new GetXmlDataField();
      field.setName("f" + i);
      field.setXPath("V");
      field.setElementType(GetXmlDataField.getElementTypeCode(GetXmlDataField.ELEMENT_TYPE_NODE));
      field.setType(ValueMetaFactory.getValueMetaName(IValueMeta.TYPE_STRING));
      field.setLength(-1);
      field.setPrecision(-1);
      field.setTrimType(trimTypes[i]);
      fields.add(field);
    }
    GetXmlDataMeta getXmlDataMeta = new GetXmlDataMeta();
    getXmlDataMeta.setEncoding(Const.UTF_8);
    getXmlDataMeta.setAFile(false);
    getXmlDataMeta.setInFields(true);
    getXmlDataMeta.setLoopXPath("R");
    getXmlDataMeta.setXmlField("xml");
    getXmlDataMeta.setInputFields(fields);
    TransformMeta getXmlData =
        new TransformMeta(
            registry.getPluginId(TransformPluginType.class, getXmlDataMeta),
            "get xml data",
            getXmlDataMeta);
    pipelineMeta.addTransform(getXmlData);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(injector, getXmlData));

    DummyMeta dummyMeta = new DummyMeta();
    TransformMeta dummy =
        new TransformMeta(
            registry.getPluginId(TransformPluginType.class, dummyMeta), "dummy", dummyMeta);
    pipelineMeta.addTransform(dummy);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(getXmlData, dummy));

    Pipeline pipeline = new LocalPipelineEngine(pipelineMeta);
    pipeline.prepareExecution();
    RowTransformCollector collector = new RowTransformCollector();
    pipeline.getTransform("dummy", 0).addRowListener(collector);
    RowProducer producer = pipeline.addRowProducer("injector", 0);
    pipeline.startThreads();

    RowMeta inputRowMeta = new RowMeta();
    inputRowMeta.addValueMeta(new ValueMetaString("xml"));
    producer.putRow(inputRowMeta, new Object[] {"<R><V>" + value + "</V></R>"});
    producer.finished();
    pipeline.waitUntilFinished();

    List<RowMetaAndData> rows = collector.getRowsWritten();
    assertEquals(1, rows.size());
    assertEquals(0, pipeline.getErrors());
    return rows.get(0).getData();
  }
}
