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

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.hop.beam.core.BeamDefaults;
import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.pipeline.HopPipelineMetaToBeamPipelineConverter;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.transforms.mqtt.BeamMqttInputMeta;
import org.apache.hop.beam.transforms.window.BeamTimestampMeta;
import org.apache.hop.beam.transforms.window.BeamWindowMeta;
import org.apache.hop.beam.transforms.window.WindowTriggerType;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.HashPartitionField;
import org.apache.hop.pipeline.HashPartitioner;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RebalancePartitioner;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transforms.addsequence.AddSequenceMeta;
import org.apache.hop.pipeline.transforms.groupby.Aggregation;
import org.apache.hop.pipeline.transforms.groupby.GroupByMeta;
import org.apache.hop.pipeline.transforms.groupby.GroupingField;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.GGroup;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * How the Beam engines feed rows to a Hop transform: row by row with one completed batch per
 * bundle, or, for a transform that needs the whole stream, all rows at once with one end of input.
 */
class WholeStreamPipelineTest extends SingleTransformPipelineTestBase {

  private static final String EMPTY_FILE = "/tmp/customers/io/customers-none.txt";

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTheTransforms() throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        BatchCountingTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        LastRowOnlyTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        BundleEndWriterTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        GroupByMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        MemoryGroupByMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        SortRowsMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        UniqueRowsMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ThreeRowsPerRowTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ReadAheadTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ReadAheadRowByRowTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        RowsPerRowRowByRowTransformMeta.class.getName(),
        TransformPluginType.class,
        Transform.class);
    BatchCountingTransform.ROWS.set(0);
    BatchCountingTransform.BATCHES.set(0);
    LastRowOnlyTransform.ROWS_AT_END.clear();
    LastRowOnlyTransform.DISPOSED_AFTER_THE_STREAM.clear();
  }

  /**
   * Row by row a transform used to complete a batch after every row: a writer flushed, a group
   * ended, per row. Now the batch completes at the end of a bundle.
   */
  @Test
  void aBatchCompletesPerBundleNotPerRow() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "batch-per-bundle",
                INPUT_CUSTOMERS_FILE,
                new BatchCountingTransformMeta(),
                BatchCountingTransformMeta.ID));

    assertEquals(100, lines.size());
    assertEquals(100, BatchCountingTransform.ROWS.get());
    int batches = BatchCountingTransform.BATCHES.get();
    assertTrue(
        batches >= 1 && batches < 100,
        "expected a completed batch per bundle, not per row: " + batches + " for 100 rows");
  }

  /**
   * Rows a transform writes when the bundle ends, as JSON output writes its last block, are passed
   * on. They used to be left behind and cleared by the next element.
   */
  @Test
  void rowsWrittenAtTheEndOfABundleArePassedOn() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "bundle-end",
                INPUT_CUSTOMERS_FILE,
                new BundleEndWriterTransformMeta(),
                BundleEndWriterTransformMeta.ID));

    assertEquals(100, lines.size());
  }

  /** Blocking transform and the like get all rows at once, and see the end of their input once. */
  @Test
  void aWholeStreamTransformSeesAllRowsAndOneEndOfInput() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "whole-stream",
                INPUT_CUSTOMERS_FILE,
                new LastRowOnlyTransformMeta(),
                LastRowOnlyTransformMeta.ID));

    assertEquals(1, lines.size(), "only the last row: " + lines);
    assertEquals(List.of(100), LastRowOnlyTransform.ROWS_AT_END);
  }

  /**
   * A whole-stream transform is disposed once its stream ends, so that it closes its files and
   * commits: Dataflow doesn't promise to call the teardown, where it was disposed before. The
   * teardown doesn't dispose it a second time.
   */
  @Test
  void aWholeStreamTransformIsDisposedAfterItsStream() throws Exception {
    runAndGetOutputLines(
        pipeline(
            "whole-stream-dispose",
            INPUT_CUSTOMERS_FILE,
            new LastRowOnlyTransformMeta(),
            LastRowOnlyTransformMeta.ID));

    assertEquals(List.of(true), LastRowOnlyTransform.DISPOSED_AFTER_THE_STREAM);
  }

  /**
   * Without rows the transform still runs and sees the end of its input, as Detect empty stream
   * needs.
   */
  @Test
  void aWholeStreamTransformRunsOnAnEmptyInput() throws Exception {
    Files.writeString(new File(EMPTY_FILE).toPath(), "");
    clearOutputFolder();
    createRunPipeline(
        variables,
        pipeline(
            "whole-stream-empty",
            EMPTY_FILE,
            new LastRowOnlyTransformMeta(),
            LastRowOnlyTransformMeta.ID));

    assertEquals(List.of(0), LastRowOnlyTransform.ROWS_AT_END);
  }

  /** Group by without group fields aggregates all the rows, as on the local engine. */
  @Test
  void aGroupByWithoutGroupFieldsAggregatesAllRows() throws Exception {
    List<String> lines =
        runAndGetOutputLines(pipeline("group-all", INPUT_CUSTOMERS_FILE, countAll(), "GroupBy"));

    assertEquals(List.of("100"), lines.stream().map(String::trim).toList());
  }

  /**
   * With group fields Group by needs the rows of a group next to each other. Beam groups the rows
   * on the group fields first, so every group gives one row, as on the local engine.
   */
  @Test
  void aGroupByWithGroupFieldsGivesOneRowPerGroup() throws Exception {
    GroupByMeta groupBy = countAll();
    groupBy.setGroupingFields(new ArrayList<>(List.of(new GroupingField("state"))));

    List<String> lines =
        runAndGetOutputLines(pipeline("group-state", INPUT_CUSTOMERS_FILE, groupBy, "GroupBy"));

    assertEquals(countsPerColumn(9), countsPerFirstAndLastValue(lines));
  }

  /**
   * Unique rows compares each row with the one before it, so it needs equal rows next to each
   * other. Beam groups the rows on the compare fields first: one row per state code, with the
   * number of rows that had it.
   */
  @Test
  void uniqueRowsGivesOneRowPerKey() throws Exception {
    UniqueRowsMeta unique = new UniqueRowsMeta();
    unique.setCompareFields(new ArrayList<>(List.of(new UniqueField("stateCode", false))));
    unique.setCountRows(true);
    unique.setCountField("rows");

    List<String> lines =
        runAndGetOutputLines(pipeline("unique-state", INPUT_CUSTOMERS_FILE, unique, "Unique"));

    Map<String, Long> counts = new TreeMap<>();
    for (String line : lines) {
      String[] values = line.split(",");
      counts.merge(values[8].trim(), Long.parseLong(values[values.length - 1].trim()), Long::sum);
    }
    assertEquals(counts.size(), lines.size(), "one line per state code: " + lines);
    assertEquals(countsPerColumn(8), counts);
  }

  /**
   * Partitioned on another field than it groups on, Group by still reads the rows of a group one
   * after the other within a partition. Beam would mix the groups of a partition otherwise.
   */
  @Test
  void aPartitionedGroupByGivesOneRowPerGroupOfAPartition() throws Exception {
    GroupByMeta groupBy = countAll();
    groupBy.setGroupingFields(new ArrayList<>(List.of(new GroupingField("state"))));
    PipelineMeta pipelineMeta =
        pipeline("group-state-partitioned", INPUT_CUSTOMERS_FILE, groupBy, "GroupBy");
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta(
            HashPartitioner.ID, new PartitionSchema("one", List.of("P1")));
    ((HashPartitioner) partitioning.getPartitioner()).getFields().add(new HashPartitionField("id"));
    pipelineMeta.findTransform("transform").setTransformPartitioningMeta(partitioning);

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(countsPerColumn(9), countsPerFirstAndLastValue(lines));
  }

  /**
   * After a Beam window a bundle holds the same key for several windows: every group stays in its
   * window, as with a Memory group by Beam runs itself.
   */
  @ParameterizedTest
  @ValueSource(strings = {"1", "SINGLE_BEAM"})
  void aGroupByInAWindowGivesOneRowPerGroupOfAWindow(String copies) throws Exception {
    MemoryGroupByMeta memoryGroupBy = new MemoryGroupByMeta();
    memoryGroupBy.setGroups(List.of(new GGroup("stateCode")));
    memoryGroupBy.setAggregates(
        List.of(new GAggregate("rows", "id", MemoryGroupByMeta.GroupType.CountAll, null)));
    List<String> nativeLines =
        sorted(
            runAndGetOutputLines(windowedGroups("window-native", "MemoryGroupBy", memoryGroupBy)));
    GroupByMeta groupBy = countAll();
    groupBy.setGroupingFields(new ArrayList<>(List.of(new GroupingField("stateCode"))));
    PipelineMeta pipelineMeta = windowedGroups("window-group", "GroupBy", groupBy);
    pipelineMeta.findTransform("transform").setCopiesString(copies);

    List<String> lines = sorted(runAndGetOutputLines(pipelineMeta));

    assertEquals(withoutSpaces(nativeLines), withoutSpaces(lines));
    // The rows are spread over several windows: several groups of one state
    assertTrue(lines.size() > distinctStates(lines), lines.toString());
  }

  /** {@link #windowed} without the grouping after the transform. */
  private PipelineMeta windowedGroups(String name, String pluginId, ITransformMeta groupBy)
      throws Exception {
    PipelineMeta pipelineMeta = windowed(name, true, pluginId, groupBy);
    TransformMeta after = pipelineMeta.findTransform("GROUP");
    for (int i = pipelineMeta.nrPipelineHops() - 1; i >= 0; i--) {
      PipelineHopMeta hop = pipelineMeta.getPipelineHop(i);
      if (hop.getFromTransform().equals(after) || hop.getToTransform().equals(after)) {
        pipelineMeta.removePipelineHop(i);
      }
    }
    pipelineMeta.removeTransform(pipelineMeta.indexOfTransform(after));
    pipelineMeta.addPipelineHop(
        new PipelineHopMeta(
            pipelineMeta.findTransform("transform"), pipelineMeta.findTransform("OUTPUT")));
    return pipelineMeta;
  }

  private static List<String> withoutSpaces(List<String> lines) {
    return lines.stream().map(line -> line.replace(" ", "")).toList();
  }

  /**
   * With SINGLE_BEAM as its number of copies a transform that needs its rows grouped on a key gets
   * all the groups in one run, each still whole.
   */
  @Test
  void aGroupByThatIsSetToRunOnceKeepsItsGroupsWhole() throws Exception {
    GroupByMeta groupBy = countAll();
    groupBy.setGroupingFields(new ArrayList<>(List.of(new GroupingField("state"))));
    PipelineMeta pipelineMeta = pipeline("group-single", INPUT_CUSTOMERS_FILE, groupBy, "GroupBy");
    pipelineMeta.findTransform("transform").setCopiesString("SINGLE_BEAM");

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(countsPerColumn(9), countsPerFirstAndLastValue(lines));
  }

  /** In windows a partition is never complete: Beam says so before it runs. */
  @Test
  void aPartitionedTransformInAWindowIsRefused() throws Exception {
    PipelineMeta pipelineMeta =
        windowed("partitioned-window", true, ThreeRowsPerRowTransformMeta.ID, threeRowsPerRow());
    pipelineMeta
        .findTransform("transform")
        .setTransformPartitioningMeta(
            new TransformPartitioningMeta(
                RebalancePartitioner.ID, new PartitionSchema("two", List.of("P1", "P2"))));

    Exception refused =
        assertThrows(Exception.class, () -> createRunPipeline(variables, pipelineMeta));

    StringBuilder messages = new StringBuilder();
    for (Throwable t = refused; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    assertTrue(messages.toString().contains("rows in windows"), messages.toString());
  }

  /** The number of rows per value of a column of the customers file. */
  private static Map<String, Long> countsPerColumn(int column) throws Exception {
    Map<String, Long> counts = new TreeMap<>();
    for (String line : Files.readAllLines(new File(INPUT_CUSTOMERS_FILE).toPath())) {
      if (!line.isBlank()) {
        counts.merge(line.split(";")[column].trim(), 1L, Long::sum);
      }
    }
    return counts;
  }

  /** The output lines as their first value and a number in their last, adding up repeats. */
  private static Map<String, Long> countsPerFirstAndLastValue(List<String> lines) {
    Map<String, Long> counts = new TreeMap<>();
    for (String line : lines) {
      String[] values = line.split(",");
      counts.merge(values[0].trim(), Long.parseLong(values[values.length - 1].trim()), Long::sum);
    }
    assertEquals(counts.size(), lines.size(), "one line per group: " + lines);
    return counts;
  }

  /**
   * A pipeline that sorts in front of a Merge join for the Hop engine runs on Beam too: Sort rows
   * passes every row on, unsorted, because Beam does not keep the order of rows between transforms.
   */
  @Test
  void sortRowsPassesEveryRowOn() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline("sort-pass-through", INPUT_CUSTOMERS_FILE, sortOnState(), "SortRows"));

    assertEquals(100, lines.size());
  }

  /** Only passing unique rows needs the sort, so Sort rows with that option is refused. */
  @Test
  void sortRowsThatOnlyPassesUniqueRowsIsRefused() throws Exception {
    SortRowsMeta sortRows = sortOnState();
    sortRows.setOnlyPassingUniqueRows(true);
    PipelineMeta pipelineMeta = pipeline("sort-unique", INPUT_CUSTOMERS_FILE, sortRows, "SortRows");

    Exception refused =
        assertThrows(Exception.class, () -> createRunPipeline(variables, pipelineMeta));

    assertTrue(
        causes(refused).contains(HopPipelineMetaToBeamPipelineConverter.SORT_ROWS_UNIQUE_ROWS),
        causes(refused));
  }

  /**
   * A reader fed by a field writes several rows per input row, one per call. Row by row it fell
   * behind its input, and lost the rows it still owed at the end of the last bundle. Once per
   * bundle it writes them all.
   */
  @Test
  void aReaderFedByAFieldWritesEveryRowItOwes() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "three-rows-per-row",
                INPUT_CUSTOMERS_FILE,
                new ThreeRowsPerRowTransformMeta(),
                ThreeRowsPerRowTransformMeta.ID));

    assertEquals(300, lines.size());
  }

  /**
   * A reader that writes one row per input row keeps the timestamp of every row, as row by row: a
   * window further on puts the rows in the windows of their own timestamps.
   */
  @Test
  void aReaderKeepsTheTimestampsOfItsRowsForAWindowFurtherOn() throws Exception {
    List<String> perBundle =
        sorted(
            runAndGetOutputLines(
                windowed("window-after", false, ThreeRowsPerRowTransformMeta.ID, oneRowPerRow())));
    List<String> rowByRow =
        sorted(
            runAndGetOutputLines(
                windowed(
                    "window-after-row-by-row",
                    false,
                    RowsPerRowRowByRowTransformMeta.ID,
                    oneRowPerRowRowByRow())));

    assertEquals(rowByRow, perBundle);
    // The rows are spread over several windows: several groups of one state
    assertTrue(perBundle.size() > distinctStates(perBundle), perBundle.toString());
  }

  /**
   * Add sequence numbers all rows, but each keeps its own timestamp for a window further on. In a
   * window every window has its own sequence, on one worker.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void addSequenceKeepsTheRowsInTheirWindows(boolean windowBefore) throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            AddSequenceMeta.class.getName(), TransformPluginType.class, Transform.class);
    AddSequenceMeta sequence = new AddSequenceMeta();
    sequence.setDefault();
    sequence.setValueName("nr");

    List<String> numbered =
        sorted(runAndGetOutputLines(windowed("window-nr", windowBefore, "Sequence", sequence)));
    List<String> rowByRow =
        sorted(
            runAndGetOutputLines(
                windowed(
                    "window-nr-row-by-row",
                    windowBefore,
                    RowsPerRowRowByRowTransformMeta.ID,
                    oneRowPerRowRowByRow())));

    assertEquals(rowByRow, numbered);
    assertTrue(numbered.size() > distinctStates(numbered), numbered.toString());
  }

  /**
   * A reader in a window writes its rows in the window, with a timestamp in it, as row by row: the
   * rows written at the end of a bundle got the time of day, outside the window, and a grouping in
   * the window failed.
   */
  @Test
  void aReaderInAWindowKeepsItsRowsInTheirWindow() throws Exception {
    List<String> perBundle =
        sorted(
            runAndGetOutputLines(
                windowed("window-before", true, ThreeRowsPerRowTransformMeta.ID, oneRowPerRow())));
    List<String> rowByRow =
        sorted(
            runAndGetOutputLines(
                windowed(
                    "window-before-row-by-row",
                    true,
                    RowsPerRowRowByRowTransformMeta.ID,
                    oneRowPerRowRowByRow())));

    assertEquals(rowByRow, perBundle);
    assertTrue(perBundle.size() > distinctStates(perBundle), perBundle.toString());
  }

  /**
   * A reader in a window that still owes rows at the end of a bundle writes them in the window of
   * the last row, with its timestamp: the grouping in the window counts every row.
   */
  @Test
  void aReaderInAWindowWritesTheRowsItOwesInTheWindow() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            windowed(
                "window-before-owed", true, ThreeRowsPerRowTransformMeta.ID, threeRowsPerRow()));

    long rows = lines.stream().mapToLong(line -> Long.parseLong(line.split(",", -1)[1])).sum();
    assertEquals(300, rows, lines.toString());
  }

  /**
   * A reader that reads ahead and numbers its rows runs on the whole stream. It got an iteration
   * every 1,000 rows and took the empty queue after them for the end of its input: it gets all rows
   * at once.
   */
  @Test
  void aReaderThatReadsAheadOnTheWholeStreamGetsEveryRow() throws Exception {
    String input = "/tmp/customers/io/customers-1500.txt";
    List<String> customers = Files.readAllLines(new File(INPUT_CUSTOMERS_FILE).toPath());
    List<String> lines = new ArrayList<>();
    for (int i = 0; i < 15; i++) {
      lines.addAll(customers);
    }
    Files.write(new File(input).toPath(), lines);
    ReadAheadTransformMeta meta = new ReadAheadTransformMeta();
    meta.setNumberingRows(true);

    List<String> output =
        runAndGetOutputLines(
            pipeline("read-ahead-whole-stream", input, meta, ReadAheadTransformMeta.ID));

    assertEquals(1500, output.size());
  }

  /**
   * A reader that numbers its rows after a Beam window runs on the whole stream of every window:
   * the whole stream of all rows took no windows, and the pipeline failed to start.
   */
  @Test
  void aReaderThatNumbersItsRowsInAWindowRunsOnEveryWindow() throws Exception {
    ReadAheadTransformMeta meta = new ReadAheadTransformMeta();
    meta.setNumberingRows(true);

    List<String> lines =
        runAndGetOutputLines(windowed("window-numbered", true, ReadAheadTransformMeta.ID, meta));

    long rows = lines.stream().mapToLong(line -> Long.parseLong(line.split(",", -1)[1])).sum();
    assertEquals(100, rows, lines.toString());
    // The rows are spread over several windows: several groups of one state
    assertTrue(lines.size() > distinctStates(lines), lines.toString());
  }

  /**
   * A stream never ends: a reader that numbers its rows runs once per bundle there, and numbers the
   * rows of each bundle. It was refused, as the transforms that need the whole stream.
   */
  @Test
  void aReaderThatNumbersItsRowsOnAStreamRunsPerBundle() throws Exception {
    // MQTT input reads a stream: the pipeline is only built, it needs no broker
    BeamMqttInputMeta streamMeta = new BeamMqttInputMeta();
    streamMeta.setServerUri("tcp://127.0.0.1:1883");
    streamMeta.setTopic("sensors/#");
    TransformMeta stream = new TransformMeta("BeamMqttInput", "STREAM", streamMeta);
    ReadAheadTransformMeta readerMeta = new ReadAheadTransformMeta();
    readerMeta.setNumberingRows(true);
    TransformMeta reader = new TransformMeta("transform", readerMeta);
    reader.setTransformPluginId(ReadAheadTransformMeta.ID);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("stream-numbered");
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(stream);
    pipelineMeta.addTransform(reader);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(stream, reader));

    Pipeline pipeline =
        new HopPipelineMetaToBeamPipelineConverter(
                variables, pipelineMeta, metadataProvider, NAME_RUN_CONFIG, List.of(), null)
            .createPipeline();

    List<String> names = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            names.add(node.getFullName());
          }
        });
    assertTrue(names.stream().anyMatch(name -> name.startsWith("transform")), names.toString());
    assertTrue(names.stream().noneMatch(name -> name.contains("(all rows)")), names.toString());
  }

  /**
   * The batch option fed a reader row by row again, and it lost the rows it still owed at the end:
   * a reader fed by a field runs once per bundle, with or without it.
   */
  @Test
  void aReaderWithTheBatchOptionStillWritesEveryRowItOwes() throws Exception {
    PipelineMeta pipelineMeta =
        pipeline(
            "three-rows-per-row-batch",
            INPUT_CUSTOMERS_FILE,
            new ThreeRowsPerRowTransformMeta(),
            ThreeRowsPerRowTransformMeta.ID);
    pipelineMeta
        .findTransform("transform")
        .setAttribute(BeamConst.STRING_HOP_BEAM, BeamConst.STRING_TRANSFORM_FLAG_BATCH, "true");

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(300, lines.size());
  }

  /**
   * A reader on the whole stream sends its rows with errors to the error hop: they were not passed
   * to it, and the rows with errors failed the pipeline.
   */
  @Test
  void aReaderOnTheWholeStreamSendsItsErrorsToTheErrorHop() throws Exception {
    ReadAheadTransformMeta meta = new ReadAheadTransformMeta();
    meta.setNumberingRows(true);
    meta.setSendingOddIdsToErrors(true);
    PipelineMeta pipelineMeta =
        pipeline("read-ahead-errors", INPUT_CUSTOMERS_FILE, meta, ReadAheadTransformMeta.ID);
    TransformMeta reader = pipelineMeta.findTransform("transform");
    BeamOutputMeta errorsMeta = new BeamOutputMeta();
    errorsMeta.setOutputLocation(OUTPUT_FOLDER);
    errorsMeta.setFileDefinitionName(null);
    errorsMeta.setFilePrefix("errors");
    errorsMeta.setFileSuffix(".csv");
    errorsMeta.setWindowed(false);
    TransformMeta errors = new TransformMeta("ERRORS", errorsMeta);
    errors.setTransformPluginId("BeamOutput");
    pipelineMeta.addTransform(errors);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(reader, errors));
    TransformErrorMeta errorMeta =
        new TransformErrorMeta(
            reader, errors, "nr_errors", "error_description", "error_fields", "error_codes");
    errorMeta.setEnabled(true);
    reader.setTransformErrorMeta(errorMeta);

    List<String> rows = new ArrayList<>();
    List<String> errorRows = new ArrayList<>();
    for (File file : runAndGetOutputFiles(pipelineMeta)) {
      List<String> target = file.getName().startsWith("errors") ? errorRows : rows;
      for (String line : Files.readAllLines(file.toPath())) {
        if (!line.isBlank()) {
          target.add(line);
        }
      }
    }

    assertEquals(50, rows.size(), "the rows with an even id");
    assertEquals(50, errorRows.size(), "the rows with an odd id");
    for (String line : errorRows) {
      assertTrue(line.endsWith(",id,ODD"), line);
    }
  }

  /** A reader that fails at the end of a bundle, without throwing, fails the pipeline. */
  @Test
  void aReaderThatFailsAtTheEndOfABundleFailsThePipeline() throws Exception {
    ThreeRowsPerRowTransformMeta meta = new ThreeRowsPerRowTransformMeta();
    meta.setFailingAtBundleEnd(true);
    PipelineMeta pipelineMeta =
        pipeline("fail-at-bundle-end", INPUT_CUSTOMERS_FILE, meta, ThreeRowsPerRowTransformMeta.ID);

    IPipelineEngine<PipelineMeta> engine = createRunPipeline(variables, pipelineMeta);

    assertEquals(1, engine.getErrors());
    String log = HopLogStore.getAppender().getBuffer(engine.getLogChannelId(), false).toString();
    assertTrue(log.contains("Transform 'transform' failed"), log);
  }

  /**
   * A reader that reads every file name before it opens the first file took the empty queue after
   * the first row for the end of its input. Once per bundle it reads all rows of the bundle.
   */
  @Test
  void aReaderThatReadsAheadGetsEveryRow() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "read-ahead",
                INPUT_CUSTOMERS_FILE,
                new ReadAheadTransformMeta(),
                ReadAheadTransformMeta.ID));

    assertEquals(100, lines.size());
  }

  /**
   * Row by row, a transform that asks for a row before the next one arrived and then stops would
   * lose the rows that come later: Beam fails instead.
   */
  @Test
  void aTransformThatStopsBeforeItsRowsArriveFails() throws Exception {
    PipelineMeta pipelineMeta =
        pipeline(
            "read-ahead-row-by-row",
            INPUT_CUSTOMERS_FILE,
            new ReadAheadRowByRowTransformMeta(),
            ReadAheadRowByRowTransformMeta.ID);

    IPipelineEngine<PipelineMeta> engine = createRunPipeline(variables, pipelineMeta);

    assertEquals(1, engine.getErrors());
    String log = HopLogStore.getAppender().getBuffer(engine.getLogChannelId(), false).toString();
    assertTrue(log.contains("not supported on Beam with these settings"), log);
  }

  private static SortRowsMeta sortOnState() {
    SortRowsMeta sortRows = new SortRowsMeta();
    sortRows.setDefault();
    SortRowsField state = new SortRowsField();
    state.setFieldName("state");
    sortRows.setSortFields(new ArrayList<>(List.of(state)));
    return sortRows;
  }

  private static GroupByMeta countAll() {
    GroupByMeta groupBy = new GroupByMeta();
    groupBy.setGroupingFields(new ArrayList<>());
    groupBy.setAggregations(
        new ArrayList<>(
            List.of(
                new Aggregation(
                    "rows",
                    "id",
                    Aggregation.typeGroupLongDesc[Aggregation.TYPE_GROUP_COUNT_ALL],
                    null))));
    return groupBy;
  }

  private static String causes(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /** INPUT -> the transform -> OUTPUT. */
  private PipelineMeta pipeline(
      String name, String inputFile, ITransformMeta transform, String pluginId) throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(inputFile);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta("INPUT", inputMeta);
    input.setTransformPluginId("BeamInput");

    TransformMeta middle = new TransformMeta("transform", transform);
    middle.setTransformPluginId(pluginId);

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix(name);
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("OUTPUT", outputMeta);
    output.setTransformPluginId("BeamOutput");

    pipelineMeta.addTransform(input);
    pipelineMeta.addTransform(middle);
    pipelineMeta.addTransform(output);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, middle));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(middle, output));
    return pipelineMeta;
  }

  private static ThreeRowsPerRowTransformMeta oneRowPerRow() {
    ThreeRowsPerRowTransformMeta meta = new ThreeRowsPerRowTransformMeta();
    meta.setRowsPerRow(1);
    return meta;
  }

  private static ThreeRowsPerRowTransformMeta oneRowPerRowRowByRow() {
    ThreeRowsPerRowTransformMeta meta = new RowsPerRowRowByRowTransformMeta();
    meta.setRowsPerRow(1);
    return meta;
  }

  private static ThreeRowsPerRowTransformMeta threeRowsPerRow() {
    return new ThreeRowsPerRowTransformMeta();
  }

  private static List<String> sorted(List<String> lines) {
    List<String> copy = new ArrayList<>(lines);
    Collections.sort(copy);
    return copy;
  }

  private static long distinctStates(List<String> lines) {
    return lines.stream().map(line -> line.split(",", -1)[0]).distinct().count();
  }

  /**
   * The customers with their birth date as timestamp, a reader, ten-year windows and a count per
   * state in every window. The window comes before or after the reader.
   */
  private PipelineMeta windowed(
      String name, boolean windowBeforeReader, String readerPluginId, ITransformMeta reader)
      throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(INPUT_CUSTOMERS_FILE);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta("INPUT", inputMeta);
    input.setTransformPluginId("BeamInput");

    BeamTimestampMeta timestampMeta = new BeamTimestampMeta();
    timestampMeta.setFieldName("birthdate");
    TransformMeta timestamp = new TransformMeta("TIMESTAMP", timestampMeta);
    timestamp.setTransformPluginId("BeamTimestamp");

    TransformMeta readerMeta = new TransformMeta("transform", reader);
    readerMeta.setTransformPluginId(readerPluginId);

    BeamWindowMeta windowMeta = new BeamWindowMeta();
    windowMeta.setWindowType(BeamDefaults.WINDOW_TYPE_FIXED);
    windowMeta.setDuration(Long.toString(10L * 365 * 24 * 60 * 60));
    windowMeta.setAllowedLateness("0");
    windowMeta.setTriggeringType(WindowTriggerType.None);
    TransformMeta window = new TransformMeta("WINDOW", windowMeta);
    window.setTransformPluginId("BeamWindow");

    MemoryGroupByMeta groupByMeta = new MemoryGroupByMeta();
    groupByMeta.setGroups(List.of(new GGroup("stateCode")));
    groupByMeta.setAggregates(
        List.of(new GAggregate("nrIds", "id", MemoryGroupByMeta.GroupType.CountAll, null)));
    TransformMeta groupBy = new TransformMeta("GROUP", groupByMeta);
    groupBy.setTransformPluginId("MemoryGroupBy");

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix(name);
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("OUTPUT", outputMeta);
    output.setTransformPluginId("BeamOutput");

    List<TransformMeta> chain =
        windowBeforeReader
            ? List.of(input, timestamp, window, readerMeta, groupBy, output)
            : List.of(input, timestamp, readerMeta, window, groupBy, output);
    for (TransformMeta transformMeta : chain) {
      pipelineMeta.addTransform(transformMeta);
    }
    for (int i = 1; i < chain.size(); i++) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(chain.get(i - 1), chain.get(i)));
    }
    return pipelineMeta;
  }

  /**
   * Beam has no distinct count of its own: it groups the rows on the group fields, and Hop's Memory
   * group by aggregates every group.
   */
  @Test
  void memoryGroupByWithAnAggregationBeamLacksGivesOneRowPerGroup() throws Exception {
    MemoryGroupByMeta groupBy = countDistinctStates();
    groupBy.setGroups(new ArrayList<>(List.of(new GGroup("state"))));

    List<String> lines =
        runAndGetOutputLines(
            pipeline("memory-group-state", INPUT_CUSTOMERS_FILE, groupBy, "MemoryGroupBy"));

    Map<String, Long> onePerState = countsPerColumn(9);
    onePerState.replaceAll((state, rows) -> 1L);
    assertEquals(onePerState, countsPerFirstAndLastValue(lines));
  }

  /** Without group fields it aggregates all the rows at once. */
  @Test
  void memoryGroupByWithAnAggregationBeamLacksAggregatesAllRows() throws Exception {
    List<String> lines =
        runAndGetOutputLines(
            pipeline(
                "memory-group-all", INPUT_CUSTOMERS_FILE, countDistinctStates(), "MemoryGroupBy"));

    assertEquals(
        List.of(String.valueOf(countsPerColumn(9).size())),
        lines.stream().map(String::trim).toList());
  }

  private static MemoryGroupByMeta countDistinctStates() {
    MemoryGroupByMeta groupBy = new MemoryGroupByMeta();
    groupBy.setAggregates(
        new ArrayList<>(
            List.of(
                new GAggregate(
                    "states", "state", MemoryGroupByMeta.GroupType.CountDistinct, null))));
    return groupBy;
  }
}
