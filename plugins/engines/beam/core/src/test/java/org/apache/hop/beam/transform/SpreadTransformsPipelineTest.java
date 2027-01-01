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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.stream.LongStream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.pipeline.HopPipelineMetaToBeamPipelineConverter;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.local.FileExecutionInfoLocation;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.addsequence.AddSequenceMeta;
import org.apache.hop.pipeline.transforms.blockingtransform.BlockingTransformMeta;
import org.apache.hop.pipeline.transforms.constant.ConstantField;
import org.apache.hop.pipeline.transforms.constant.ConstantMeta;
import org.apache.hop.pipeline.transforms.detectemptystream.DetectEmptyStreamMeta;
import org.apache.hop.pipeline.transforms.detectlastrow.DetectLastRowMeta;
import org.apache.hop.pipeline.transforms.reservoirsampling.ReservoirSamplingMeta;
import org.apache.hop.pipeline.transforms.samplerows.SampleRowsMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The transforms that count, sample or block the whole stream, on Beam: all the workers do the
 * work, with the result of one.
 */
class SpreadTransformsPipelineTest extends SingleTransformPipelineTestBase {

  private static final String FOLDER = "/tmp/customers/io/";

  /** Ten files with 1,000 rows together: several bundles. */
  private static final String TEN_FILES = FOLDER + "spread-rows-*.txt";

  private static final String NO_ROWS = FOLDER + "spread-none.txt";

  private static final int ROWS = 1000;

  @TempDir(cleanup = org.junit.jupiter.api.io.CleanupMode.NEVER)
  Path tempDir;

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void prepare() throws Exception {
    for (Class<?> meta :
        List.of(
            AddSequenceMeta.class,
            BlockingTransformMeta.class,
            ConstantMeta.class,
            DetectEmptyStreamMeta.class,
            DetectLastRowMeta.class,
            ReservoirSamplingMeta.class,
            SampleRowsMeta.class)) {
      PluginRegistry.getInstance()
          .registerPluginClass(meta.getName(), TransformPluginType.class, Transform.class);
    }
    List<String> customers = Files.readAllLines(new File(INPUT_CUSTOMERS_FILE).toPath());
    int id = 0;
    for (int file = 0; file < 10; file++) {
      List<String> lines = new ArrayList<>();
      for (String customer : customers) {
        // Every row has an id of its own
        lines.add(" " + ++id + customer.substring(customer.indexOf(';')));
      }
      Files.write(Path.of(FOLDER, "spread-rows-" + file + ".txt"), lines);
    }
    Files.writeString(Path.of(NO_ROWS), "");
    executionInformation(null, null);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "SINGLE_BEAM"})
  void addSequenceGivesEveryRowItsOwnValue(String copies) throws Exception {
    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "Sequence", sequence("10", "5", "99999999"));
    pipelineMeta.findTransform("transform").setCopiesString(copies);

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEveryRowIsThere(lines);
    assertEquals(
        LongStream.range(0, ROWS).mapToObj(row -> 10 + row * 5).toList(), sortedLastValues(lines));
  }

  /** Once the maximum is reached the sequence starts again, as the local engine's counter. */
  @Test
  void addSequenceStartsAgainAfterItsMaximum() throws Exception {
    List<Long> values =
        sortedLastValues(
            runAndGetOutputLines(pipeline(TEN_FILES, "Sequence", sequence("1", "1", "7"))));

    assertEquals(LongStream.range(0, ROWS).mapToObj(row -> 1 + row % 7).sorted().toList(), values);
  }

  @Test
  void addSequenceCountsDown() throws Exception {
    List<Long> values =
        sortedLastValues(
            runAndGetOutputLines(pipeline(TEN_FILES, "Sequence", sequence("0", "-2", "-9999999"))));

    assertEquals(LongStream.range(0, ROWS).mapToObj(row -> -2 * row).sorted().toList(), values);
  }

  /** The start, maximum and increment can come from another transform. */
  @Test
  void addSequenceTakesItsSettingsFromARow() throws Exception {
    PipelineMeta pipelineMeta = sequenceWithSettings("1", "start");

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEveryRowIsThere(lines);
    assertEquals(
        LongStream.range(0, ROWS).mapToObj(row -> 100 + (row % 31) * 10).sorted().toList(),
        sortedLastValues(lines));
    assertSpread(pipelineMeta, true);
  }

  @Test
  void addSequenceNeedsOneRowWithSettings() throws Exception {
    assertFails(sequenceWithSettings("1,2", "start"), "needs exactly one row");
    assertFails(sequenceWithSettings("2000", "start"), "needs exactly one row");
  }

  @Test
  void addSequenceNamesASettingItCantUse() throws Exception {
    assertFails(sequenceWithSettings("1", "nothing"), "field 'nothing' is null");
    assertFails(sequenceWithSettings("1", "missing"), "field 'missing' is not in the row");
    assertFails(sequenceWithSettings("1", "name"), "field 'name'");
  }

  /** One worker runs the Hop transform, which gives its own error. */
  @Test
  void addSequenceWithATypedSettingThatIsNoNumberFails() throws Exception {
    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "Sequence", sequence("one", "1", "9"));

    assertSpread(pipelineMeta, false);
    assertFails(pipelineMeta, "transform");
  }

  @Test
  void sampleRowsPicksEveryLineOnce() throws Exception {
    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "SampleRows", lines("1..20,55,990..2000"));

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(
        LongStream.rangeClosed(1, ROWS)
            .filter(line -> line <= 20 || line == 55 || line >= 990)
            .boxed()
            .toList(),
        sortedLastValues(lines));
    assertEquals(lines.size(), new HashSet<>(ids(lines)).size());
  }

  /** Without a field for the line number the rows stay as they are. */
  @Test
  void sampleRowsWithoutALineNumber() throws Exception {
    SampleRowsMeta meta = lines("3..12");
    meta.setLineNumberField("");

    List<String> lines = runAndGetOutputLines(pipeline(TEN_FILES, "SampleRows", meta));

    assertEquals(10, lines.size());
    lines.forEach(line -> assertEquals(10, line.split(",", -1).length, line));
  }

  @Test
  void identifyLastRowFlagsOneRow() throws Exception {
    List<String> lines =
        runAndGetOutputLines(pipeline(TEN_FILES, "DetectLastRow", lastRow("last")));

    assertEveryRowIsThere(lines);
    List<String> flags = lastValues(lines);
    assertEquals(1, Collections.frequency(flags, "Y"));
    assertEquals(ROWS - 1, Collections.frequency(flags, "N"));
  }

  @Test
  void blockingTransformPassesEveryRow() throws Exception {
    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "BlockingTransform", blocking(true));

    assertEveryRowIsThere(runAndGetOutputLines(pipelineMeta));
    assertSpread(pipelineMeta, true);
  }

  @Test
  void blockingTransformPassesOneRow() throws Exception {
    assertEquals(
        1, runAndGetOutputLines(pipeline(TEN_FILES, "BlockingTransform", blocking(false))).size());
  }

  @Test
  void detectEmptyStreamOnlyWritesARowWithoutInput() throws Exception {
    assertEquals(
        0, countRows(pipeline(TEN_FILES, "DetectEmptyStream", new DetectEmptyStreamMeta())));
    assertEquals(1, countRows(pipeline(NO_ROWS, "DetectEmptyStream", new DetectEmptyStreamMeta())));
  }

  @Test
  void reservoirSamplingPicksDifferentRows() throws Exception {
    List<String> lines =
        runAndGetOutputLines(pipeline(TEN_FILES, "ReservoirSampling", sample("50")));

    assertEquals(50, lines.size());
    assertEquals(50, new HashSet<>(ids(lines)).size());
  }

  @ParameterizedTest
  @ValueSource(strings = {"2k", "0"})
  void reservoirSamplingPassesEveryRowOfASmallStream(String size) throws Exception {
    assertEveryRowIsThere(
        runAndGetOutputLines(pipeline(TEN_FILES, "ReservoirSampling", sample(size))));
  }

  /** Without rows nothing comes out, and the run ends. */
  @Test
  void withoutRowsThereIsNoOutput() throws Exception {
    assertEquals(0, countRows(pipeline(NO_ROWS, "Sequence", sequence("1", "1", "9"))));
    assertEquals(0, countRows(pipeline(NO_ROWS, "SampleRows", lines("1..5"))));
    assertEquals(0, countRows(pipeline(NO_ROWS, "DetectLastRow", lastRow("last"))));
    assertEquals(0, countRows(pipeline(NO_ROWS, "BlockingTransform", blocking(true))));
    assertEquals(0, countRows(pipeline(NO_ROWS, "BlockingTransform", blocking(false))));
    assertEquals(0, countRows(pipeline(NO_ROWS, "ReservoirSampling", sample("5"))));
  }

  /** Every row read and written is counted once, wherever it is counted. */
  @Test
  void theMetricsCountEveryRowOnce() throws Exception {
    assertCounts(pipeline(TEN_FILES, "Sequence", sequence("1", "1", "9999")), ROWS, ROWS);
    assertCounts(pipeline(TEN_FILES, "SampleRows", lines("1..5")), ROWS, 5);
    assertCounts(pipeline(TEN_FILES, "DetectLastRow", lastRow("last")), ROWS, ROWS);
    assertCounts(pipeline(TEN_FILES, "BlockingTransform", blocking(true)), ROWS, ROWS);
    assertCounts(pipeline(TEN_FILES, "BlockingTransform", blocking(false)), ROWS, 1);
    assertCounts(pipeline(TEN_FILES, "ReservoirSampling", sample("50")), ROWS, 50);
  }

  /** The rows of a transform that Beam runs itself are in the execution information too. */
  @ParameterizedTest
  @ValueSource(strings = {"1", "SINGLE_BEAM"})
  void theExecutionInformationHasTheRows(String copies) throws Exception {
    FileExecutionInfoLocation files = new FileExecutionInfoLocation(tempDir.toString());
    metadataProvider
        .getSerializer(ExecutionInfoLocation.class)
        .save(new ExecutionInfoLocation("spread", "", "5000", "10000", "100", null, files));
    executionInformation("spread", NAME_DATA_PROFILE);

    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "Sequence", sequence("1", "1", "99999"));
    pipelineMeta.findTransform("transform").setCopiesString(copies);

    assertCounts(pipelineMeta, ROWS, ROWS);

    // The workers send their rows when they are torn down, which can be after the run
    int rows = 0;
    for (int i = 0; i < 100 && rows < 20; i++) {
      Thread.sleep(100);
      rows = sampledRows();
    }
    assertTrue(rows >= 20, "sampled rows of 'transform' in " + tempDir + ": " + rows);
  }

  /** The rows with a sequence value that the execution information has for the transform. */
  private int sampledRows() throws Exception {
    FileExecutionInfoLocation files = new FileExecutionInfoLocation(tempDir.toString());
    files.initialize(variables, metadataProvider);
    int rows = 0;
    for (Execution run :
        files.findExecutions(e -> e.getExecutionType() == ExecutionType.Pipeline)) {
      for (String transformId : files.findChildIds(ExecutionType.Pipeline, run.getId())) {
        ExecutionData data = files.getExecutionData(run.getId(), transformId);
        for (RowBuffer dataSet : data.getDataSets().values()) {
          if (dataSet.getRowMeta().indexOfValue("nr") >= 0) {
            rows += dataSet.getBuffer().size();
          }
        }
      }
    }
    files.close();
    return rows;
  }

  /** One worker only runs a transform of this kind when it is set to run once. */
  @Test
  void theWorkIsSpreadUnlessTheTransformRunsOnce() throws Exception {
    List<PipelineMeta> pipelines =
        List.of(
            pipeline(TEN_FILES, "Sequence", sequence("1", "1", "9")),
            pipeline(TEN_FILES, "SampleRows", lines("1..5")),
            pipeline(TEN_FILES, "DetectLastRow", lastRow("last")),
            pipeline(TEN_FILES, "BlockingTransform", blocking(true)),
            pipeline(TEN_FILES, "ReservoirSampling", sample("5")));
    for (PipelineMeta pipelineMeta : pipelines) {
      assertSpread(pipelineMeta, true);
      pipelineMeta.findTransform("transform").setCopiesString("SINGLE_BEAM");
      assertSpread(pipelineMeta, false);
    }
  }

  private void executionInformation(String location, String profile) throws Exception {
    var serializer = metadataProvider.getSerializer(PipelineRunConfiguration.class);
    PipelineRunConfiguration runConfiguration = serializer.load(NAME_RUN_CONFIG);
    runConfiguration.setExecutionInfoLocationName(location);
    runConfiguration.setExecutionDataProfileName(profile);
    serializer.save(runConfiguration);
  }

  private void assertCounts(PipelineMeta pipelineMeta, long read, long written) throws Exception {
    clearOutputFolder();
    IPipelineEngine<PipelineMeta> engine = runPipeline(pipelineMeta);
    String pluginId = pipelineMeta.findTransform("transform").getTransformPluginId();
    assertEquals(0, engine.getErrors(), pluginId);
    assertEquals(
        written,
        awaitMetric(engine, "transform", org.apache.hop.pipeline.Pipeline.METRIC_WRITTEN, 30_000L),
        pluginId + " written");
    assertEquals(
        read,
        awaitMetric(engine, "transform", org.apache.hop.pipeline.Pipeline.METRIC_READ, 30_000L),
        pluginId + " read");
  }

  private void assertFails(PipelineMeta pipelineMeta, String message) throws Exception {
    clearOutputFolder();
    StringBuilder messages = new StringBuilder();
    try {
      IPipelineEngine<PipelineMeta> engine = runPipeline(pipelineMeta);
      assertTrue(engine.getErrors() > 0, "the run did not fail");
      messages.append(HopLogStore.getAppender().getBuffer(engine.getLogChannelId(), true));
    } catch (Exception e) {
      for (Throwable t = e; t != null; t = t.getCause()) {
        messages.append(t.getMessage()).append('\n');
      }
    }
    assertTrue(messages.toString().contains(message), messages.toString());
  }

  /** The number of rows of a pipeline that can have none: there can be no output file then. */
  private long countRows(PipelineMeta pipelineMeta) throws Exception {
    clearOutputFolder();
    assertEquals(0, runPipeline(pipelineMeta).getErrors());
    long rows = 0;
    for (File file : new File(OUTPUT_FOLDER).listFiles((dir, name) -> name.endsWith(".csv"))) {
      rows += Files.readAllLines(file.toPath()).stream().filter(line -> !line.isBlank()).count();
    }
    return rows;
  }

  /** Whether the whole stream stays spread, or goes to one worker. */
  private void assertSpread(PipelineMeta pipelineMeta, boolean spread) throws Exception {
    pipelineMeta.lookupReferencesAfterLoading();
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
    assertEquals(
        !spread,
        names.stream().anyMatch(name -> name.contains("(all rows)")),
        pipelineMeta.getName() + ": " + names);
  }

  private static void assertEveryRowIsThere(List<String> lines) {
    assertEquals(
        LongStream.rangeClosed(1, ROWS).boxed().toList(), ids(lines).stream().sorted().toList());
  }

  private static List<Long> ids(List<String> lines) {
    return lines.stream().map(line -> Long.parseLong(line.split(",")[0].trim())).toList();
  }

  private static List<String> lastValues(List<String> lines) {
    return lines.stream().map(line -> line.substring(line.lastIndexOf(',') + 1).trim()).toList();
  }

  private static List<Long> sortedLastValues(List<String> lines) {
    return lastValues(lines).stream().map(Long::parseLong).sorted().toList();
  }

  private static AddSequenceMeta sequence(String start, String increment, String maximum) {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setValueName("nr");
    meta.setCounterUsed(true);
    meta.setDatabaseUsed(false);
    meta.setStartAt(start);
    meta.setIncrementBy(increment);
    meta.setMaxValue(maximum);
    return meta;
  }

  private static SampleRowsMeta lines(String range) {
    SampleRowsMeta meta = new SampleRowsMeta();
    meta.setLinesRange(range);
    meta.setLineNumberField("line");
    return meta;
  }

  private static DetectLastRowMeta lastRow(String field) {
    DetectLastRowMeta meta = new DetectLastRowMeta();
    meta.setResultFieldName(field);
    return meta;
  }

  private static BlockingTransformMeta blocking(boolean passAllRows) {
    BlockingTransformMeta meta = new BlockingTransformMeta();
    meta.setPassAllRows(passAllRows);
    return meta;
  }

  private static ReservoirSamplingMeta sample(String size) {
    ReservoirSamplingMeta meta = new ReservoirSamplingMeta();
    meta.setSampleSize(size);
    meta.setSeed("1");
    return meta;
  }

  /**
   * An Add sequence that takes its settings from the lines {@code lines} of the customers, with
   * constants: 100 up to 400 in steps of 10.
   */
  private PipelineMeta sequenceWithSettings(String lines, String startField) throws Exception {
    AddSequenceMeta meta = sequence("1", "1", "9");
    meta.setConfigurationTransform("SETTINGS");
    meta.setStartField(startField);
    meta.setEndField("end");
    meta.setIncrementField("step");
    PipelineMeta pipelineMeta = pipeline(TEN_FILES, "Sequence", meta);

    TransformMeta source = input("SETTINGS INPUT", INPUT_CUSTOMERS_FILE);
    SampleRowsMeta sampleMeta = lines(lines);
    sampleMeta.setLineNumberField("");
    TransformMeta sample = new TransformMeta("LINES", sampleMeta);
    sample.setTransformPluginId("SampleRows");
    ConstantMeta constantMeta = new ConstantMeta();
    constantMeta
        .getFields()
        .addAll(
            List.of(
                new ConstantField("start", "Integer", "100"),
                new ConstantField("end", "Integer", "400"),
                new ConstantField("step", "Integer", "10"),
                new ConstantField("nothing", "Integer", "")));
    TransformMeta settings = new TransformMeta("SETTINGS", constantMeta);
    settings.setTransformPluginId("Constant");
    for (TransformMeta transformMeta : List.of(source, sample, settings)) {
      pipelineMeta.addTransform(transformMeta);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, sample));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(sample, settings));
    pipelineMeta.addPipelineHop(
        new PipelineHopMeta(settings, pipelineMeta.findTransform("transform")));
    return pipelineMeta;
  }

  private TransformMeta input(String name, String location) throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);
    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(location);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta(name, inputMeta);
    input.setTransformPluginId("BeamInput");
    return input;
  }

  /** INPUT -> transform -> OUTPUT. */
  private PipelineMeta pipeline(String inputLocation, String pluginId, ITransformMeta meta)
      throws Exception {
    TransformMeta input = input("INPUT", inputLocation);
    TransformMeta transform = new TransformMeta("transform", meta);
    transform.setTransformPluginId(pluginId);

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix("spread");
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("OUTPUT", outputMeta);
    output.setTransformPluginId("BeamOutput");

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("spread-" + pluginId);
    pipelineMeta.setMetadataProvider(metadataProvider);
    for (TransformMeta transformMeta : List.of(input, transform, output)) {
      pipelineMeta.addTransform(transformMeta);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, transform));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(transform, output));
    return pipelineMeta;
  }
}
