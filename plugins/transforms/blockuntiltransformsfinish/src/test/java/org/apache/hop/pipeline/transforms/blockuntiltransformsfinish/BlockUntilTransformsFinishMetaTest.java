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

package org.apache.hop.pipeline.transforms.blockuntiltransformsfinish;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.PipelineBufferDeadlockAnalyzer;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.Test;

class BlockUntilTransformsFinishMetaTest {

  @Test
  void onlyIndependentCompletionWaitsSuppressWarningsButNotObservation() {
    final var pipeline = new PipelineMeta();
    final var fountain = new TransformMeta("Fountain", new DummyMeta());
    final var amber = new TransformMeta("Amber", new DummyMeta());
    final var indigo = new TransformMeta("Indigo", new DummyMeta());
    final var bell = new TransformMeta("Bell", new DummyMeta());
    final var barrier = new BlockUntilTransformsFinishMeta();
    final var canvas = new TransformMeta("Canvas", barrier);
    List.of(fountain, amber, indigo, bell, canvas).forEach(pipeline::addTransform);
    for (final var pigment : List.of(amber, indigo)) {
      pipeline.addPipelineHop(new PipelineHopMeta(fountain, pigment));
      pipeline.addPipelineHop(new PipelineHopMeta(pigment, canvas));
    }
    final var signal = new PipelineHopMeta(fountain, bell);
    pipeline.addPipelineHop(signal);
    barrier.getBlockingTransforms().add(new BlockingTransform("Bell", "0"));
    assertEquals(1, PipelineBufferDeadlockAnalyzer.analyze(pipeline).size());
    signal.setEnabled(false);
    assertEquals(0, PipelineBufferDeadlockAnalyzer.analyze(pipeline).size());
    assertEquals(2, PipelineBufferDeadlockAnalyzer.observationHops(pipeline).size());
    barrier.getBlockingTransforms().add(new BlockingTransform("Amber", "0"));
    assertEquals(1, PipelineBufferDeadlockAnalyzer.analyze(pipeline).size());
    barrier.setBlockingTransforms(List.of(new BlockingTransform("Missing", "0")));
    final var unresolved = PipelineBufferDeadlockAnalyzer.plan(pipeline, null);
    assertEquals(0, unresolved.risks().size());
    assertEquals(2, unresolved.completionHops().size());
  }

  @Test
  void testXmlRoundTrip() throws Exception {
    BlockUntilTransformsFinishMeta meta = new BlockUntilTransformsFinishMeta();
    meta.getBlockingTransforms().add(new BlockingTransform("A", "0"));
    meta.getBlockingTransforms().add(new BlockingTransform("B", "1"));
    meta.getBlockingTransforms().add(new BlockingTransform("C", "2"));
    String xml = meta.getXml();

    String transformXml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + xml
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    BlockUntilTransformsFinishMeta meta2 = new BlockUntilTransformsFinishMeta();
    meta2.loadXml(XmlHandler.loadXmlString(transformXml, TransformMeta.XML_TAG), null);

    // The blocking transforms come back in the same order with their copy numbers
    List<BlockingTransform> loaded = meta2.getBlockingTransforms();
    assertEquals(3, loaded.size());
    String[] names = {"A", "B", "C"};
    for (int i = 0; i < names.length; i++) {
      assertEquals(names[i], loaded.get(i).getName());
      assertEquals(String.valueOf(i), loaded.get(i).getCopyNr());
    }
  }
}
