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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyData;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.joda.time.Instant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** How a transform reads the groups of a bundle, one after the other in one run. */
class TransformFnGroupsTest {

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        SortRowsMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        CatchingTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  /**
   * The rows of many small groups don't all wait in memory until the bundle ends: the transform
   * reads them every {@link TransformFn#WHOLE_STREAM_ITERATION_SIZE} rows, whatever group they are
   * in.
   */
  @Test
  void smallGroupsDontWaitForTheEndOfTheBundle() throws Exception {
    TransformFn fn = transformFn("Dummy", new DummyMeta());
    List<HopRow> written = new ArrayList<>();
    int size = TransformFn.WHOLE_STREAM_ITERATION_SIZE;
    int waiting = 0;
    for (long n = 0; n < 3L * size + 10; n++) {
      fn.processGroup(
          List.of(new HopRow(new Object[] {n}, 1)),
          INIT_CONTEXT,
          (tag, row) -> written.add(row),
          GlobalWindow.INSTANCE,
          Instant.EPOCH);
      waiting = Math.max(waiting, (int) n + 1 - written.size());
    }
    assertTrue(waiting <= size, waiting + " rows waited");

    fn.finishRun((tag, row) -> written.add(row));

    assertEquals(3 * size + 10, written.size());
  }

  /**
   * A transform that writes all its rows at the end of its input, such as Sort rows or Blocking
   * transform, passes them on one by one: together they can be more than fits in memory.
   */
  @Test
  void rowsArePassedOnWhileTheTransformWritesThem() throws Exception {
    TransformFn fn = transformFn("SortRows", sortOnN());
    List<Long> writtenBefore = new ArrayList<>();

    fn.processWholeStream(rows(5), INIT_CONTEXT, (tag, row) -> writtenBefore.add(linesWritten(fn)));

    assertEquals(List.of(0L, 1L, 2L, 3L, 4L), writtenBefore);
  }

  /**
   * The transforms further on can run while a row is passed on, and fail. The run fails then, also
   * when the transform that wrote the row catches the error.
   */
  @Test
  void aFailureFurtherOnFailsTheRun() throws Exception {
    TransformFn fn = transformFn(CatchingTransformMeta.ID, new CatchingTransformMeta());
    AtomicInteger passedOn = new AtomicInteger();

    HopException failure =
        assertThrows(
            HopException.class,
            () ->
                fn.processWholeStream(
                    rows(5),
                    INIT_CONTEXT,
                    (tag, row) -> {
                      if (passedOn.incrementAndGet() == 2) {
                        throw new IllegalStateException("disk full");
                      }
                    }));

    assertEquals("disk full", failure.getCause().getMessage());
  }

  /** The rows of a run are counted until the run ends. */
  @Test
  void aRunCountsItsRows() throws Exception {
    TransformFn fn = transformFn("Dummy", new DummyMeta());
    TransformFn.TupleOutputContext<HopRow> output = (tag, row) -> {};

    fn.processGroup(rows(5), INIT_CONTEXT, output, GlobalWindow.INSTANCE, Instant.EPOCH);
    fn.processGroup(rows(7), INIT_CONTEXT, output, GlobalWindow.INSTANCE, Instant.EPOCH);
    assertEquals(12, fn.getRunRows());

    fn.finishRun(output);
    assertEquals(0, fn.getRunRows());
  }

  private static long linesWritten(TransformFn fn) {
    return fn.executor.getPipeline().getTransform("transform", 0).getLinesWritten();
  }

  private static SortRowsMeta sortOnN() {
    SortRowsMeta sortRows = new SortRowsMeta();
    sortRows.setDefault();
    SortRowsField n = new SortRowsField();
    n.setFieldName("n");
    sortRows.setSortFields(new ArrayList<>(List.of(n)));
    return sortRows;
  }

  private static List<HopRow> rows(int count) {
    return LongStream.range(0, count).mapToObj(n -> new HopRow(new Object[] {n}, 1)).toList();
  }

  /** The function that runs a transform on rows with one field, n. */
  private static TransformFn transformFn(String pluginId, ITransformMeta meta) throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    PipelineRunConfiguration runConfiguration = new PipelineRunConfiguration();
    runConfiguration.setName("groups");
    runConfiguration.setEngineRunConfiguration(new LocalPipelineRunConfiguration());
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);
    return new TransformFn(
        List.of(),
        new SerializableMetadataProvider(metadataProvider).toJson(),
        "transform",
        pluginId,
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + meta.getXml()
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
  }

  private static final TransformFn.InitContext INIT_CONTEXT =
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

  /** Passes its rows on, and only notes an error when that fails, as some transforms do. */
  @Transform(
      id = CatchingTransformMeta.ID,
      name = "Catching test transform",
      description = "Catches every error",
      categoryDescription = "Testing")
  public static class CatchingTransformMeta
      extends BaseTransformMeta<CatchingTransform, DummyData> {
    static final String ID = "CatchingTestTransform";
  }

  public static class CatchingTransform extends BaseTransform<CatchingTransformMeta, DummyData> {
    public CatchingTransform(
        TransformMeta transformMeta,
        CatchingTransformMeta meta,
        DummyData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      Object[] row = getRow();
      if (row == null) {
        setOutputDone();
        return false;
      }
      try {
        putRow(getInputRowMeta(), row);
      } catch (Exception e) {
        logBasic("Skipping a row: " + e.getMessage());
      }
      return true;
    }
  }
}
