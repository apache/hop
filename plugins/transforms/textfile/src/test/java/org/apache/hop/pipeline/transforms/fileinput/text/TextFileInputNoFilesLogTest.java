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

package org.apache.hop.pipeline.transforms.fileinput.text;

import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.addFile;
import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.addOptionalFile;
import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.csvMeta;
import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.run;
import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.runWithFilenames;
import static org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.write;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.fileinput.InputFile;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.transforms.file.BaseFileInputTransform;
import org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputHarness.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies Basic-level warning logging when Text File Input finds or receives no files to process.
 * Expected warning text comes from {@code BaseFileInputTransform.Log.Warning.NoFilesFound};
 * required-file failures continue to fail as before without adding a redundant warning.
 */
class TextFileInputNoFilesLogTest {

  private static final String NO_FILES_WARNING_KEY =
      "BaseFileInputTransform.Log.Warning.NoFilesFound";

  @TempDir Path dir;

  @BeforeAll
  static void initHop() throws Exception {
    TextFileInputHarness.initHop();
  }

  private static String noFilesWarningMessage() {
    String message = BaseMessages.getString(BaseFileInputTransform.class, NO_FILES_WARNING_KEY);
    assertFalse(message.isBlank(), "Empty i18n message: " + NO_FILES_WARNING_KEY);
    assertFalse(message.startsWith("!"), "Missing i18n key: " + NO_FILES_WARNING_KEY);
    return message;
  }

  private static String noFilesSpecifiedMessage() {
    return BaseMessages.getString(
        BaseFileInputTransform.class, "BaseFileInputTransform.Log.Error.NoFilesSpecified");
  }

  /** An optional missing file logs a Basic warning once and succeeds with zero rows. */
  @Test
  void logsBasicWarningWhenOptionalFileIsMissing() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    addOptionalFile(meta, dir.resolve("missing.csv").toString());

    Result result = run(meta, 1, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /** A directory wildcard matching no files logs a Basic warning once. */
  @Test
  void logsBasicWarningWhenWildcardMatchesNoFiles() throws Exception {
    write(dir, "other.txt", "1\n");
    TextFileInputMeta meta = csvMeta("a");
    InputFile inputFile = new InputFile();
    inputFile.setFileName(dir.toString());
    inputFile.setFileMask(".*\\.csv");
    inputFile.setFileRequired(false);
    meta.getFileInput().getInputFiles().add(inputFile);

    Result result = run(meta, 1, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /** An empty configured file list logs a Basic warning once. */
  @Test
  void logsBasicWarningWhenNoFilesConfigured() throws Exception {
    TextFileInputMeta meta = csvMeta("a");

    Result result = run(meta, 1, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /**
   * Reading an existing file must never emit the no-files warning, including after the last file
   * finishes.
   */
  @Test
  void doesNotLogWarningWhenFilesAreFound() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    addOptionalFile(meta, write(dir, "input.csv", "1\n2\n").toString());

    Result result = run(meta, 1, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of("1", "2"), result.lines());
    assertTrue(result.log().contains("Opening file:"), result.log());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /** The warning is emitted at Basic level, so ERROR-level logs stay quiet. */
  @Test
  void doesNotLogWarningBelowBasicLogLevel() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    addOptionalFile(meta, dir.resolve("missing.csv").toString());

    Result result = run(meta, 1, LogLevel.ERROR);

    assertEquals(0, result.errors(), result.log());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /**
   * A missing required file still fails during init without emitting the non-error no-files
   * warning.
   */
  @Test
  void doesNotLogWarningWhenRequiredFileFailsInit() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    addFile(meta, dir.resolve("missing.csv"));

    Result result = run(meta, 1, LogLevel.BASIC);

    assertTrue(result.errors() > 0, result.log());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /**
   * When a required file is missing and Ignore errors is enabled, the no-files warning is logged
   * once after the missing-required-files warning.
   */
  @Test
  void logsBasicWarningAfterMissingRequiredFilesWhenErrorsIgnored() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    meta.getErrorHandling().setErrorIgnored(true);
    addFile(meta, dir.resolve("missing.csv"));

    Result result = run(meta, 1, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    String warning = noFilesWarningMessage();
    assertEquals(1, StringUtils.countMatches(result.log(), warning), result.log());
    int missingIndex = result.log().indexOf("Required files");
    int noFilesIndex = result.log().indexOf(warning);
    assertTrue(missingIndex >= 0 && missingIndex < noFilesIndex, result.log());
  }

  /**
   * Receiving zero filename rows from a previous transform logs the Basic warning once and does not
   * emit a duplicate Detailed NoFilesSpecified line.
   */
  @Test
  void logsBasicWarningOnceWhenAcceptingFilenamesReceivesNoRows() throws Exception {
    TextFileInputMeta meta = csvMeta("a");

    Result result = runWithFilenames(meta, 1, List.of(), LogLevel.DETAILED);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
    assertFalse(result.log().contains(noFilesSpecifiedMessage()), result.log());
  }

  /**
   * When accepting filenames fails because the filename field does not exist, the transform stops
   * with an error and must not log a misleading no-files warning.
   */
  @Test
  void doesNotLogWarningWhenAcceptingFilenameFieldIsMissing() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    Path existing = write(dir, "input.csv", "1\n");

    Result result =
        runWithFilenames(meta, 1, List.of(existing), true, "no-such-field", LogLevel.BASIC);

    assertTrue(result.errors() > 0, result.log());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /**
   * Without parallel reading, when 2 filename rows are distributed across 3 copies, the idle copy
   * receives zero rows while the other copies read the files, so no warning or NoFilesSpecified
   * line is logged.
   */
  @Test
  void doesNotLogWarningWithMultipleCopiesWhenOnlySomeReceiveFilenameRows() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    List<Path> files =
        List.of(write(dir, "first.csv", "1\n2\n"), write(dir, "second.csv", "3\n4\n"));

    Result result = runWithFilenames(meta, 3, files, LogLevel.DETAILED);

    assertEquals(0, result.errors(), result.log());
    List<String> sortedLines = new ArrayList<>(result.lines());
    sortedLines.sort(null);
    assertEquals(List.of("1", "2", "3", "4"), sortedLines);
    assertTrue(
        result.rowsByCopy().stream().anyMatch(List::isEmpty),
        "expected at least one copy to receive no filename rows: " + result.rowsByCopy());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
    assertFalse(result.log().contains(noFilesSpecifiedMessage()), result.log());
  }

  /**
   * Without parallel reading, 3 copies with an empty static file list log the Basic warning once
   * across all copies.
   */
  @Test
  void logsBasicWarningOnceWithMultipleCopiesWhenStaticFileListIsEmpty() throws Exception {
    TextFileInputMeta meta = csvMeta("a");

    Result result = run(meta, 3, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /**
   * Without parallel reading, 3 copies receiving zero filename rows log the Basic warning once
   * across all copies and emit no Detailed NoFilesSpecified line.
   */
  @Test
  void logsBasicWarningOnceWithMultipleCopiesWhenAcceptingFilenamesReceivesNoRows()
      throws Exception {
    TextFileInputMeta meta = csvMeta("a");

    Result result = runWithFilenames(meta, 3, List.of(), LogLevel.DETAILED);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
    assertFalse(result.log().contains(noFilesSpecifiedMessage()), result.log());
  }

  /**
   * Without parallel reading, when 2 filename rows with a missing filename field fail on two copies
   * while a third copy receives no rows, the transform fails with no misleading no-files warning.
   */
  @Test
  void doesNotLogWarningWithMultipleCopiesWhenAcceptingFilenameFieldIsMissing() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    List<Path> files = List.of(write(dir, "first.csv", "1\n"), write(dir, "second.csv", "2\n"));

    Result result = runWithFilenames(meta, 3, files, true, "no-such-field", LogLevel.BASIC);

    assertTrue(result.errors() > 0, result.log());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /**
   * When running in parallel with multiple copies and no static files exist, the Basic warning is
   * logged once across all copies.
   */
  @Test
  void logsBasicWarningOnceInParallelModeWhenNoStaticFilesFound() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    meta.getContent().setRunningInParallel(true);
    meta.getContent().setChunkSize("1KB");
    addOptionalFile(meta, dir.resolve("missing.csv").toString());

    Result result = run(meta, 3, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /**
   * When running in parallel and all copies receive zero filename rows, the Basic warning is logged
   * once across all copies.
   */
  @Test
  void logsBasicWarningOnceInParallelModeWhenAcceptingFilenamesReceivesNoRows() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    meta.getContent().setRunningInParallel(true);
    meta.getContent().setChunkSize("1KB");

    Result result = runWithFilenames(meta, 3, List.of(), LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of(), result.lines());
    assertEquals(1, StringUtils.countMatches(result.log(), noFilesWarningMessage()), result.log());
  }

  /**
   * Parallel regression guard: when a single small file yields one chunk for four copies, copies
   * that immediately receive no chunk from the queue must not log a false no-files warning.
   */
  @Test
  void doesNotLogWarningInParallelModeWhenIdleCopiesGetNoChunk() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    meta.getContent().setRunningInParallel(true);
    meta.getContent().setChunkSize("1KB");
    addOptionalFile(meta, write(dir, "small.csv", "1\n2\n").toString());

    Result result = run(meta, 4, LogLevel.BASIC);

    assertEquals(0, result.errors(), result.log());
    assertEquals(List.of("1", "2"), result.lines());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
  }

  /**
   * Parallel + accepting filenames regression guard: when 2 filename rows are distributed across 3
   * copies, the third copy receives zero filename rows locally before sharing chunks from the other
   * copies, so no warning or NoFilesSpecified message may be logged.
   */
  @Test
  void doesNotLogWarningInParallelModeWhenOnlySomeCopiesReceiveFilenameRows() throws Exception {
    TextFileInputMeta meta = csvMeta("a");
    meta.getContent().setRunningInParallel(true);
    meta.getContent().setChunkSize("1KB");
    List<Path> files =
        List.of(write(dir, "first.csv", "1\n2\n"), write(dir, "second.csv", "3\n4\n"));

    Result result = runWithFilenames(meta, 3, files, LogLevel.DETAILED);

    assertEquals(0, result.errors(), result.log());
    assertEquals(4, result.lines().size());
    assertFalse(result.log().contains(noFilesWarningMessage()), result.log());
    assertFalse(result.log().contains(noFilesSpecifiedMessage()), result.log());
  }
}
