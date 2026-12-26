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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.joda.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** How a transform reads the groups of a bundle, one after the other in one run. */
class TransformFnGroupsTest {

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  /**
   * The rows of many small groups don't all wait in memory until the bundle ends: the transform
   * reads them every {@link TransformFn#WHOLE_STREAM_ITERATION_SIZE} rows, whatever group they are
   * in.
   */
  @Test
  void smallGroupsDontWaitForTheEndOfTheBundle() throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    PipelineRunConfiguration runConfiguration = new PipelineRunConfiguration();
    runConfiguration.setName("groups");
    runConfiguration.setEngineRunConfiguration(new LocalPipelineRunConfiguration());
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);
    TransformFn fn =
        new TransformFn(
            List.of(),
            new SerializableMetadataProvider(metadataProvider).toJson(),
            "pass",
            "Dummy",
            XmlHandler.openTag(TransformMeta.XML_TAG)
                + new DummyMeta().getXml()
                + XmlHandler.closeTag(TransformMeta.XML_TAG),
            JsonRowMeta.toJson(rowMeta),
            false,
            List.of(),
            List.of(),
            List.of(),
            null,
            "groups",
            "parent",
            List.of());
    TransformFn.InitContext initContext =
        new TransformFn.InitContext() {
          @Override
          public <T> T sideInput(PCollectionView<T> view) {
            return null;
          }

          @Override
          public PipelineOptions getPipelineOptions() {
            return PipelineOptionsFactory.create();
          }
        };
    List<HopRow> written = new ArrayList<>();
    int size = TransformFn.WHOLE_STREAM_ITERATION_SIZE;
    int waiting = 0;
    for (long n = 0; n < 3L * size + 10; n++) {
      fn.processGroup(
          List.of(new HopRow(new Object[] {n}, 1)),
          initContext,
          (tag, row) -> written.add(row),
          GlobalWindow.INSTANCE,
          Instant.EPOCH);
      waiting = Math.max(waiting, (int) n + 1 - written.size());
    }
    assertTrue(waiting <= size, waiting + " rows waited");

    fn.finishRun((tag, row) -> written.add(row));

    assertEquals(3 * size + 10, written.size());
  }
}
