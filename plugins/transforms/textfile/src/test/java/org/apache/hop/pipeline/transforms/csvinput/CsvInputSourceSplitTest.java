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

package org.apache.hop.pipeline.transforms.csvinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Exercises source splits through independently initialized CSV parser instances. */
class CsvInputSourceSplitTest extends CsvInputUnitTestBase {
  private TransformMockHelper<CsvInputMeta, CsvInputData> transformMockHelper;

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeEach
  void setUp() {
    transformMockHelper =
        TransformMockUtil.getTransformMockHelper(
            CsvInputMeta.class, CsvInputData.class, "CsvInputSourceSplitTest");
  }

  @AfterEach
  void cleanUp() {
    transformMockHelper.cleanUp();
  }

  @Test
  void oneByteNewLineIndicator_NewLineAtTheEnd_2Threads() throws Exception {
    final int totalNumberOfTransforms = 2;
    final String fileContent = "a;1\r" + "b;2\r";

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(1, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(1, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void oneByteNewLineIndicator_NoNewLineAtTheEnd_2Threads() throws Exception {
    final int totalNumberOfTransforms = 2;

    final String fileContent = "a;1\r" + "b;2\r" + "c;3";

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(2, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(1, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void PDI_15162_mixedByteNewLineIndicator_NewLineAtTheEnd_2Threads() throws Exception {
    final int totalNumberOfTransforms = 2;

    final String fileContent =
        "ab;111\r\n"
            + "bc;222\r\n"
            + "cd;333\r\n"
            + "de;444\r\n"
            + "ef;555\r"
            + "fg;666\r\n"
            + "gh;777\r\n"
            + "hi;888\r\n"
            + "ij;999\r"
            + "jk;000\r";

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(5, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(5, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void PDI_15162_mixedByteNewLineIndicator_NoNewLineAtTheEnd_2Threads() throws Exception {
    final int totalNumberOfTransforms = 2;

    final String fileContent =
        "ab;111\r\n"
            + "bc;222\r\n"
            + "cd;333\r\n"
            + "de;444\r\n"
            + "ef;555\r"
            + "fg;666\r\n"
            + "gh;777\r\n"
            + "hi;888\r\n"
            + "ij;999\r"
            + "jk;000";

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(5, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(5, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void twoByteNewLineIndicator_NewLineAtTheEnd_2Threads() throws Exception {
    final String fileContent = "a;1\r\n" + "b;2\r\n";
    final int totalNumberOfTransforms = 2;

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(1, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(1, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void twoByteNewLineIndicator_NoNewLineAtTheEnd_2Threads() throws Exception {
    final String fileContent = "a;1\r\n" + "b;2";
    final int totalNumberOfTransforms = 2;

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    int t1 = createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms);
    int t2 = createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms);

    assertEquals(2, t1 + t2);
  }

  @Test
  void twoByteNewLineIndicator_NewLineAtTheEnd_3Threads() throws Exception {
    final String fileContent =
        "a;1\r\n" + "b;2\r\n"
            // thread 1 should read until this line
            + "c;3\r\n" + "d;4\r\n"
            // thread 2 should read until this line
            + "e;5\r\n" + "f;6\r\n";
    // thread 3 should read until this line

    final int totalNumberOfTransforms = 3;

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(2, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(2, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
    assertEquals(2, createAndRunOneTransform(sharedFile, 2, totalNumberOfTransforms));
  }

  /**
   * Here files content is 16 bytes summary, where 8 of this bytes is the first line, 5 is the
   * second one, 3 is the last.
   *
   * <p>As we are running this with 2 threads, we expect: 1st thread to read 1st line 2nd thread to
   * read 2nd and 3d line.
   */
  @Test
  void mixedBytesNewLineIndicator_NoNewLineAtTheEnd_2Threads() throws Exception {
    final String fileContent = "abcd;1\r\n" + "b;2\r\n" + "d;3";

    final int totalNumberOfTransforms = 2;

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(1, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(2, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void mixedBytesNewLineIndicator_NewLineAtTheEnd_2Threads() throws Exception {
    final String fileContent = "abcd;1\r\n" + "b;2\r" + "d;3\r";

    final int totalNumberOfTransforms = 2;

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    assertEquals(1, createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms));
    assertEquals(2, createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms));
  }

  @Test
  void PDI_16589_twoByteNewLineIndicator_withHeaders_NewLineAtTheEnd_4Threads() throws Exception {
    final int totalNumberOfTransforms = 4;

    final String fileContent =
        "Col1,Col2\r\n"
            + "a,1\r\n"
            + "b,2\r\n"
            + "c,3\r\n"
            + "d,4\r\n"
            + "e,5\r\n"
            + "f,6\r\n"
            + "g,7\r\n"
            + "h,8\r\n"
            + "i,9\r\n"
            + "jk,10\r\n"
            + "lm,11\r\n";

    File sharedFile = createTestFile(StandardCharsets.UTF_8, fileContent);

    int t1 = createAndRunOneTransform(sharedFile, 0, totalNumberOfTransforms, true, ",");
    int t2 = createAndRunOneTransform(sharedFile, 1, totalNumberOfTransforms, true, ",");
    int t3 = createAndRunOneTransform(sharedFile, 2, totalNumberOfTransforms, true, ",");
    int t4 = createAndRunOneTransform(sharedFile, 3, totalNumberOfTransforms, true, ",");

    assertEquals(11, t1 + t2 + t3 + t4);
  }

  @Test
  void standaloneDescriptorsReadBomHeaderCrLfUtf8AndUnterminatedTailExactlyOnce() throws Exception {
    File file =
        createTestFile(StandardCharsets.UTF_8, "\uFEFFid,val\r\n1,été\r\n2,\"東京,市\"\r\n3,🙂");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), true, ",");
    meta.setFilename("${CSV_FILE}");
    Variables variables = new Variables();
    variables.setVariable("CSV_FILE", file.toURI().toString());

    List<SourceSplit> splits = plan(meta, variables, 25);
    assertTrue(splits.size() > 1);
    List<List<String>> rows = new ArrayList<>();
    long previousEnd = 0;
    for (SourceSplit split : splits) {
      assertEquals(file.toPath().toAbsolutePath(), Path.of(split.location()));
      assertEquals(previousEnd, split.start());
      assertTrue(split.start() < split.end());
      previousEnd = split.end();
      // Neither a copy count nor access to the planning variables is required on a worker.
      rows.addAll(processRows(createCsvInput(meta, 0, split)));
    }
    assertEquals(Files.size(file.toPath()), previousEnd);
    assertEquals(List.of(List.of("1", "été"), List.of("2", "東京,市"), List.of("3", "🙂")), rows);
  }

  @Test
  void rowOwnershipMatchesSerialParserAcrossConsecutiveNewlinesAndLongRows() throws Exception {
    File file =
        createTestFile(StandardCharsets.UTF_8, "1;a\r\n\r\n\n2;" + "é".repeat(400) + "\r\n3;z");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    meta.setRunningInParallel(false);
    List<List<String>> serial = processRows(createCsvInput(meta, 0, null));
    meta.setRunningInParallel(true);
    List<List<String>> parallel = new ArrayList<>();
    List<SourceSplit> splits = plan(meta, new Variables(), 300);
    assertTrue(splits.size() > 1);
    for (SourceSplit split : splits) {
      parallel.addAll(processRows(createCsvInput(meta, 0, split)));
    }
    assertEquals(serial, parallel);
  }

  @Test
  void boundaryScanFindsTheNextRowAcrossReadAheadBlocks() throws Exception {
    final var firstRow = "x".repeat(22_000) + ";a\r\n";
    final var file = createTestFile(StandardCharsets.UTF_8, firstRow + "2;b\r\n3;c");
    final var meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    final var splits = plan(meta, new Variables(), 4);

    assertEquals(
        List.of(
            new SourceSplit(file.getAbsolutePath(), 0, firstRow.length()),
            new SourceSplit(file.getAbsolutePath(), firstRow.length(), Files.size(file.toPath()))),
        splits);
    assertEquals(
        List.of(List.of("2", "b"), List.of("3", "c")),
        processRows(createCsvInput(meta, 0, splits.getLast())));
  }

  @Test
  void splitPathDoesNotReplaceAnObservableFilenameValue() throws Exception {
    final var file = createTestFile(StandardCharsets.UTF_8, "1;a\n2;b");
    final var meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    meta.setFilename(file.toURI().toString());
    meta.setFilenameField("source_filename");
    meta.setIncludingFilename(true);

    assertTrue(plan(meta, new Variables(), 2).isEmpty());
    assertEquals(
        List.of(List.of("1", "a", meta.getFilename()), List.of("2", "b", meta.getFilename())),
        processRows(createCsvInput(meta, 0, null)));
  }

  @Test
  void tinyAndEmptyFilesDoNotCreateEmptyRangeDescriptors() throws Exception {
    File file = createTestFile(StandardCharsets.UTF_8, "x;1");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    List<SourceSplit> splits = plan(meta, new Variables(), 64);
    assertEquals(List.of(new SourceSplit(file.getAbsolutePath(), 0, 3)), splits);
    assertEquals(
        List.of(List.of("x", "1")), processRows(createCsvInput(meta, 0, splits.getFirst())));

    meta.setFilename(createTestFile(StandardCharsets.UTF_8, "").getAbsolutePath());
    assertTrue(plan(meta, new Variables(), 64).isEmpty());
  }

  @Test
  void unsupportedParallelOptionsDoNotPlanRanges() throws Exception {
    File file = createTestFile(StandardCharsets.UTF_8, "1;a\n2;b");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    Variables variables = new Variables();
    meta.setRunningInParallel(false);
    assertTrue(plan(meta, variables, 4).isEmpty());
    meta.setRunningInParallel(true);
    meta.setNewlinePossibleInFields(true);
    assertTrue(plan(meta, variables, 4).isEmpty());
    meta.setNewlinePossibleInFields(false);
    meta.setRowNumField("rownum");
    assertTrue(plan(meta, variables, 4).isEmpty());
    meta.setRowNumField(null);
    meta.setEncoding("UTF-16LE");
    assertTrue(plan(meta, variables, 4).isEmpty());
    meta.setEncoding("UTF-8");
    File utf16 = createTestFile(StandardCharsets.UTF_16, "1;a\n2;b");
    meta.setFilename(utf16.getAbsolutePath());
    assertTrue(plan(meta, variables, 4).isEmpty());
  }

  @Test
  void unsupportedStaticCopiesReadOnlyOnceWithoutDescriptors() throws Exception {
    File file = createTestFile(StandardCharsets.UTF_8, "1;a\n2;b");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    meta.setNewlinePossibleInFields(true);
    when(transformMockHelper.transformMeta.getCopies(any())).thenReturn(3);

    assertEquals(
        List.of(List.of("1", "a"), List.of("2", "b")), processRows(createCsvInput(meta, 0, null)));
    assertTrue(processRows(createCsvInput(meta, 1, null)).isEmpty());
    assertTrue(processRows(createCsvInput(meta, 2, null)).isEmpty());
  }

  @Test
  void upstreamFilenamesDoNotPlanRangesOrEnableLegacyByteQuotas() throws Exception {
    File file = createTestFile(StandardCharsets.UTF_8, "1;a\n2;b");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    meta.setFilenameField("filename");
    when(transformMockHelper.pipelineMeta.findPreviousTransforms(transformMockHelper.transformMeta))
        .thenReturn(List.of(new TransformMeta()));
    when(transformMockHelper.transformMeta.getCopies(any())).thenReturn(3);

    assertTrue(plan(meta, new Variables(), 3).isEmpty());
    assertFalse(createCsvInput(meta, 0, null).init());
  }

  @Test
  void unexpectedEnclosedLineBreakFailsSplitInsteadOfContinuingIntoAnotherRange() throws Exception {
    File file = createTestFile(StandardCharsets.UTF_8, "1;\"a\nb\"\n2;c");
    CsvInputMeta meta = createMeta(file, createInputFileFields("id", "val"), false, ";");
    SourceSplit split = plan(meta, new Variables(), 4).getFirst();
    assertThrows(HopException.class, () -> processRows(createCsvInput(meta, 0, split)));
  }

  private List<List<String>> processRows(CsvInput csvInput) throws Exception {
    List<List<String>> rows = new ArrayList<>();
    assertTrue(csvInput.init());
    csvInput.addRowListener(
        new RowAdapter() {
          @Override
          public void rowWrittenEvent(IRowMeta rowMeta, Object[] row) {
            List<String> values = new ArrayList<>();
            for (int i = 0; i < rowMeta.size(); i++) {
              values.add((String) row[i]);
            }
            rows.add(values);
          }
        });
    try {
      while (csvInput.processRow()) {
        // Read to completion.
      }
      return rows;
    } finally {
      csvInput.dispose();
    }
  }

  private CsvInput createCsvInput(CsvInputMeta meta, int copyNr, SourceSplit split) {
    CsvInput input =
        new CsvInput(
            transformMockHelper.transformMeta,
            meta,
            new CsvInputData(),
            copyNr,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    if (split != null) {
      input.setSourceSplit(split);
    }
    return input;
  }

  private List<SourceSplit> plan(CsvInputMeta meta, Variables variables, int desiredSplits)
      throws HopException {
    return meta.planSourceSplits(
        transformMockHelper.pipelineMeta,
        transformMockHelper.transformMeta,
        variables,
        desiredSplits);
  }

  private int createAndRunOneTransform(
      File sharedFile, int transformNr, int totalNumberOfTransforms) throws Exception {
    return createAndRunOneTransform(sharedFile, transformNr, totalNumberOfTransforms, false, ";");
  }

  private int createAndRunOneTransform(
      File sharedFile,
      int transformNr,
      int totalNumberOfTransforms,
      boolean headersPresent,
      String delimiter)
      throws Exception {
    CsvInputMeta meta =
        createMeta(
            sharedFile, createInputFileFields("Field_000", "Field_001"), headersPresent, delimiter);
    when(transformMockHelper.transformMeta.getCopies(any())).thenReturn(totalNumberOfTransforms);
    return processRows(createCsvInput(meta, transformNr, null)).size();
  }

  private CsvInputMeta createMeta(
      File file, CsvInputField[] fields, boolean headerPresent, String delimiter) {
    CsvInputMeta meta = createMeta(file, fields);
    meta.setDelimiter(delimiter);
    meta.setEnclosure("\"");
    meta.setHeaderPresent(headerPresent);
    meta.setRunningInParallel(true);
    return meta;
  }
}
