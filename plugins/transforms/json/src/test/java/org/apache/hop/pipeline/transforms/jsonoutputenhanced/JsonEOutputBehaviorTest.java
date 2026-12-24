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

package org.apache.hop.pipeline.transforms.jsonoutputenhanced;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class JsonEOutputBehaviorTest {
  private final String base = "ram:///enhanced-json-" + UUID.randomUUID();

  @BeforeAll
  static void initialize() throws HopException {
    HopClientEnvironment.init();
  }

  @AfterEach
  void removeFiles() throws Exception {
    try (FileObject file = HopVfs.getFileObject(base)) {
      if (file.exists()) {
        file.deleteAll();
      }
    }
  }

  private JsonEOutputMeta meta(JsonEOutputMeta.OperationType operation) {
    JsonEOutputMeta meta = new JsonEOutputMeta();
    meta.setOperationType(operation);
    meta.setOutputValue("rows");
    meta.setJsonBloc("");
    meta.setEncoding("UTF-8");
    JsonEOutputField field = new JsonEOutputField();
    field.setFieldName("payload");
    field.setElementName("payload");
    meta.getOutputFields().add(field);
    meta.getFileSettings().setFileName(base + "/out");
    meta.getFileSettings().setExtension("json");
    meta.getFileSettings().setCreateParentFolder(true);
    meta.getFileSettings().setDoNotOpenNewFileInit(true);
    return meta;
  }

  private static String read(String path) throws Exception {
    try (FileObject file = HopVfs.getFileObject(path);
        var input = HopVfs.getInputStream(file)) {
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static JsonNode parse(String json) throws Exception {
    return HopJson.newMapper()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .readTree(json);
  }

  private static String payload(String value) {
    return HopJson.newMapper().createObjectNode().put("payload", value).toString();
  }

  private static IRowMeta rowMeta(String... names) {
    IRowMeta row = new RowMeta();
    for (String name : names) {
      row.addValueMeta(new ValueMetaString(name));
    }
    return row;
  }

  private static final class Harness implements AutoCloseable {
    final TransformMockHelper<JsonEOutputMeta, JsonEOutputData> helper;
    final List<RowMetaAndData> written = new ArrayList<>();
    final JsonEOutputData data;
    final JsonEOutput transform;

    Harness(JsonEOutputMeta meta, IRowMeta inputMeta, Object[]... rows) {
      helper =
          new TransformMockHelper<>("enhanced JSON", JsonEOutputMeta.class, JsonEOutputData.class);
      when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
          .thenReturn(helper.iLogChannel);
      when(helper.pipeline.isRunning()).thenReturn(true);
      when(helper.transformMeta.getTransform()).thenReturn(meta);
      var iterator = Arrays.asList(rows).iterator();
      data = new JsonEOutputData();
      transform =
          new JsonEOutput(
              helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline) {
            @Override
            public Object[] getRow() {
              return iterator.hasNext() ? iterator.next() : null;
            }

            @Override
            public void putRow(IRowMeta rowMeta, Object[] row) {
              written.add(new RowMetaAndData(rowMeta.clone(), row.clone()));
            }
          };
      transform.setInputRowMeta(inputMeta);
    }

    void run() throws HopException {
      assertTrue(transform.init());
      while (transform.processRow()) {
        // Drain the real transform through EOF.
      }
    }

    @Override
    public void close() {
      try {
        transform.dispose();
      } finally {
        helper.cleanUp();
      }
    }
  }

  @Test
  void missingRuntimeGroupKeyIsAnActionableError() {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.OUTPUT_VALUE);
    meta.getKeyFields().add(new JsonEOutputKeyField("gone"));
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"x"})) {
      assertTrue(h.transform.init());
      HopException error = assertThrows(HopException.class, h.transform::processRow);
      assertTrue(error.getMessage().contains("gone"), error.getMessage());
    }
  }

  @Test
  void missingKeyIsNamedDuringSchemaDiscovery() {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.OUTPUT_VALUE);
    meta.getKeyFields().add(new JsonEOutputKeyField("gone"));
    IRowMeta input = rowMeta("payload");
    HopTransformException error =
        assertThrows(
            HopTransformException.class,
            () -> meta.getFields(input, "json", null, null, new Variables(), null));
    assertTrue(error.getMessage().contains("gone"), error.getMessage());
    assertEquals("payload", input.getValueMeta(0).getName());
  }

  @Test
  void bothKeepsRowShapeAndWritesEveryGroup() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.BOTH);
    JsonEOutputKeyField key = new JsonEOutputKeyField("grp");
    key.setElementName("group");
    meta.getKeyFields().add(key);
    try (Harness h =
        new Harness(
            meta,
            rowMeta("grp", "payload"),
            new Object[] {"a", "x"},
            new Object[] {"a", "y"},
            new Object[] {"b", "z"})) {
      h.run();
      assertEquals(2, h.written.size());
      for (RowMetaAndData row : h.written) {
        assertEquals(row.getRowMeta().size(), row.getData().length);
        assertTrue(row.getRowMeta().indexOfValue("grp") >= 0);
        assertEquals(-1, row.getRowMeta().indexOfValue("group"));
      }
    }
    JsonNode file = parse(read(base + "/out.json"));
    assertEquals(2, file.size());
    assertEquals("a", file.get(0).get("group").asText());
    assertEquals(2, file.get(0).get("rows").size());
    assertEquals("z", file.get(1).get("rows").get("payload").asText());
  }

  @Test
  void keySuggestionsExcludeLiveOutputAndExistingKeys() {
    assertEquals(
        List.of("grp"),
        JsonEOutputDialog.suggestKeyFieldNames(
            rowMeta("payload", "grp", "already"), List.of("payload"), List.of("already")));
    assertEquals(
        List.of(),
        JsonEOutputDialog.suggestKeyFieldNames(
            rowMeta("payload", "grp"), List.of("payload"), List.of("grp")));
  }

  @Test
  void disposalClosesAnActiveFileGenerator() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    try (Harness h =
        new Harness(
            meta, rowMeta("payload"), new Object[] {"a"}, new Object[] {"b"}, new Object[] {"c"})) {
      assertTrue(h.transform.init());
      assertTrue(h.transform.processRow());
      assertTrue(h.transform.processRow());
      var generator = h.data.fileGenerator;
      assertNotNull(generator);
      h.transform.dispose();
      assertTrue(generator.isClosed());
      assertNull(h.data.fileGenerator);
      assertNull(h.data.writer);
    }
  }

  /**
   * The pipeline attached to issue #2569: pretty-printed file output, one group key with an element
   * name, a JSON block around the file, and a mix of one-row and many-row groups. Parsed structure
   * is what matters; pretty-print whitespace is not.
   */
  @Test
  void issue2569SampleGroupsPrettyFileByKeyAlias() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setOutputValue("lvl1Details");
    meta.setJsonBloc("result");
    meta.setJsonPrettified(true);
    meta.getOutputFields().clear();
    JsonEOutputField field2 = new JsonEOutputField();
    field2.setFieldName("Field2");
    field2.setElementName("campo2");
    JsonEOutputField field3 = new JsonEOutputField();
    field3.setFieldName("Field3");
    field3.setElementName("campo3");
    meta.getOutputFields().add(field2);
    meta.getOutputFields().add(field3);
    JsonEOutputKeyField key = new JsonEOutputKeyField("Field1");
    key.setElementName("recordKey");
    meta.getKeyFields().add(key);

    RowMeta input = new RowMeta();
    input.addValueMeta(new ValueMetaString("Field1"));
    input.addValueMeta(new ValueMetaString("Field2"));
    input.addValueMeta(new ValueMetaInteger("Field3"));
    try (Harness h =
        new Harness(
            meta,
            input,
            new Object[] {"A", "B", 2L},
            new Object[] {"B", "C", 1L},
            new Object[] {"B", "C", 2L},
            new Object[] {"B", "D", 4L},
            new Object[] {"C", "F", 5L},
            new Object[] {"C", "F", 6L},
            new Object[] {"C", "V", 6L},
            new Object[] {"C", "B", 7L})) {
      h.run();
    }
    String content = read(base + "/out.json");
    assertTrue(content.contains("\n"), content);
    JsonNode file = parse(content);
    JsonNode result = file.get("result");
    assertEquals(3, result.size());
    assertEquals("A", result.get(0).get("recordKey").asText());
    assertEquals("B", result.get(0).get("lvl1Details").get("campo2").asText());
    assertEquals(2, result.get(0).get("lvl1Details").get("campo3").asInt());
    assertFalse(result.get(0).get("lvl1Details").isArray());
    assertEquals(3, result.get(1).get("lvl1Details").size());
    assertEquals(4, result.get(1).get("lvl1Details").get(2).get("campo3").asInt());
    assertEquals(4, result.get(2).get("lvl1Details").size());
    assertEquals("B", result.get(2).get("lvl1Details").get(3).get("campo2").asText());
    assertEquals(7, result.get(2).get("lvl1Details").get(3).get("campo3").asInt());
  }

  @Test
  void ndjsonAppendEscapesEmbeddedNewlines() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.getFileSettings().setFileAppended(true);
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"a\nb"})) {
      h.run();
    }
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"c\rd"})) {
      h.run();
    }
    String content = read(base + "/out.json");
    assertEquals(payload("a\nb") + "\n" + payload("c\rd") + "\n", content);
    List<String> lines = content.lines().toList();
    assertEquals(2, lines.size());
    assertEquals("a\nb", parse(lines.get(0)).get("payload").asText());
    assertEquals("c\rd", parse(lines.get(1)).get("payload").asText());
  }

  @Test
  void ndjsonSplitsRecordsWithoutOuterArrays() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.setUseArrayWithSingleInstance(true);
    meta.getFileSettings().setSplitOutputAfter(2);
    try (Harness h =
        new Harness(
            meta, rowMeta("payload"), new Object[] {"x"}, new Object[] {"y"}, new Object[] {"z"})) {
      h.run();
      assertEquals(3, h.written.size());
    }
    assertEquals(payload("x") + "\n" + payload("y") + "\n", read(base + "/out_0.json"));
    assertEquals(payload("z") + "\n", read(base + "/out_1.json"));
    try (FileObject extra = HopVfs.getFileObject(base + "/out_2.json")) {
      assertFalse(extra.exists());
    }
  }

  @Test
  void ndjsonWrapsEachCompleteGroup() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.BOTH);
    meta.setNewlineDelimited(true);
    meta.setJsonBloc("data");
    JsonEOutputKeyField key = new JsonEOutputKeyField("grp");
    key.setElementName("group");
    meta.getKeyFields().add(key);
    try (Harness h =
        new Harness(
            meta,
            rowMeta("grp", "payload"),
            new Object[] {"a", "x"},
            new Object[] {"a", "y"},
            new Object[] {"b", "z"})) {
      h.run();
      assertEquals(2, h.written.size());
    }
    List<String> lines = read(base + "/out.json").lines().toList();
    assertEquals(2, lines.size());
    JsonNode first = parse(lines.get(0)).get("data");
    JsonNode last = parse(lines.get(1)).get("data");
    assertEquals("a", first.get("group").asText());
    assertEquals(2, first.get("rows").size());
    assertEquals("b", last.get("group").asText());
    assertEquals("z", last.get("rows").get("payload").asText());
  }

  @Test
  void ndjsonRejectsPrettyPrintingBeforeOpeningFile() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.setJsonPrettified(true);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"x"})) {
      assertFalse(h.transform.init());
    }
    try (FileObject file = HopVfs.getFileObject(base + "/out.json")) {
      assertFalse(file.exists());
    }
  }

  @Test
  void ndjsonRejectsNonUtf8BeforeOpeningFile() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.setEncoding("UTF-16");
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"x"})) {
      assertFalse(h.transform.init());
    }
    try (FileObject file = HopVfs.getFileObject(base + "/out.json")) {
      assertFalse(file.exists());
    }
  }

  @Test
  void ndjsonRejectsAppendWithoutFinalLf() throws Exception {
    String existing = payload("old");
    try (FileObject folder = HopVfs.getFileObject(base)) {
      folder.createFolder();
    }
    try (var out = HopVfs.getOutputStream(base + "/out.json", false)) {
      out.write(existing.getBytes(StandardCharsets.UTF_8));
    }
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.getFileSettings().setFileAppended(true);
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"new"})) {
      assertTrue(h.transform.init());
      HopException error = assertThrows(HopException.class, h.transform::processRow);
      assertTrue(error.getMessage().contains("must end with LF"), error.getMessage());
      assertFalse(error.getMessage().contains("Could not open file"), error.getMessage());
      assertFalse(error.getMessage().contains("Error opening new file"), error.getMessage());
      assertFalse(error.getMessage().contains("Error writing"), error.getMessage());
      verify(h.helper.iLogChannel, never())
          .logError(argThat((String message) -> message.contains("Could not open file")));
    }
    assertEquals(existing, read(base + "/out.json"));
  }

  @Test
  void ndjsonAppendBoundaryIsReportedWhenTheFileIsOpenedAtInit() throws Exception {
    String existing = payload("old");
    try (FileObject folder = HopVfs.getFileObject(base)) {
      folder.createFolder();
    }
    try (var out = HopVfs.getOutputStream(base + "/out.json", false)) {
      out.write(existing.getBytes(StandardCharsets.UTF_8));
    }
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setNewlineDelimited(true);
    meta.getFileSettings().setFileAppended(true);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h = new Harness(meta, rowMeta("payload"), new Object[] {"new"})) {
      assertFalse(h.transform.init());
      verify(h.helper.iLogChannel)
          .logError(
              argThat((String message) -> message != null && message.contains("must end with LF")));
      verify(h.helper.iLogChannel, never())
          .logError(argThat((String message) -> message.contains("Could not open file")));
      verify(h.helper.iLogChannel, never())
          .logError(argThat((String message) -> message.contains("Error opening new file")));
    }
    assertEquals(existing, read(base + "/out.json"));
  }

  @Test
  void disposeWritesParkedItemAndSkipsTheOpenGroup() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    JsonEOutputKeyField key = new JsonEOutputKeyField("grp");
    key.setElementName("group");
    meta.getKeyFields().add(key);
    try (Harness h =
        new Harness(
            meta, rowMeta("grp", "payload"), new Object[] {"a", "x"}, new Object[] {"b", "y"})) {
      assertTrue(h.transform.init());
      assertNotNull(h.data.writer);
      assertTrue(h.transform.processRow());
      assertEquals(0, h.data.fileItemCount);
      assertTrue(h.transform.processRow());
      assertEquals(1, h.data.fileItemCount);
      assertNotNull(h.data.pendingFileItem);
      assertNull(h.data.fileGenerator);
      h.transform.dispose();
      assertNull(h.data.writer);
      assertNull(h.data.pendingFileItem);
      assertEquals(0, h.data.fileItemCount);
      assertEquals(0L, h.transform.getErrors());
    }
    JsonNode file = parse(read(base + "/out.json"));
    assertEquals("a", file.get("group").asText());
    assertEquals("x", file.get("rows").get("payload").asText());
    assertFalse(file.toString().contains("\"b\""), file.toString());
    assertFalse(file.toString().contains("\"y\""), file.toString());
  }

  /**
   * Without group keys every row is written to the file as it arrives (#2929): no row is kept in
   * memory and the bytes reach the file before the input ends.
   */
  @Test
  void rowsWithoutGroupKeysAreStreamedToTheFile() throws Exception {
    final int rows = 1000;
    final String value = "x".repeat(100);
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.setJsonBloc("data");
    Object[][] input = new Object[rows][];
    for (int i = 0; i < rows; i++) {
      input[i] = new Object[] {value};
    }
    try (Harness h = new Harness(meta, rowMeta("payload"), input)) {
      assertTrue(h.transform.init());
      assertTrue(h.data.streamFileRows);
      assertFalse(h.data.collectGroupItems);
      for (int i = 1; i <= rows; i++) {
        assertTrue(h.transform.processRow());
        assertTrue(h.data.jsonKeyGroupItems.isEmpty(), "row " + i + " was kept in memory");
        assertEquals(i, h.data.fileItemCount);
        if (i > 1) {
          assertNull(h.data.pendingFileItem, "row " + i + " was parked instead of written");
        }
      }
      // About 115KB of rows, only the stream buffers may still hold some of it.
      long writtenBeforeEnd = h.data.countingStream.getCount();
      assertTrue(writtenBeforeEnd > 50_000, writtenBeforeEnd + " bytes written before the end");
      assertFalse(h.transform.processRow());
      assertEquals(0L, h.transform.getErrors());
    }
    JsonNode data = parse(read(base + "/out.json")).get("data");
    assertEquals(rows, data.size());
    assertEquals(value, data.get(0).get("payload").asText());
    assertEquals(value, data.get(rows - 1).get("payload").asText());
  }

  /** In a Beam context every bundle writes a complete JSON document to a file of its own. */
  @Test
  void writesADocumentPerBeamBundle() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h =
        new Harness(
            meta, rowMeta("payload"), new Object[] {"a"}, new Object[] {"b"}, new Object[] {"c"})) {
      when(h.helper.iLogChannel.getLogChannelId()).thenReturn("channel");
      h.data.setBeamContext(true);
      h.data.setBeamBundleNr(1);
      h.helper.pipeline.setEngineBundleNr(1);
      assertTrue(h.transform.init());
      assertNull(h.data.writer, "the file opens with the first item of a bundle, not at init");

      assertTrue(h.transform.processRow());
      assertTrue(h.transform.processRow());
      h.transform.batchComplete();
      h.transform.finishBundle();
      assertNull(h.data.writer);
      JsonNode first = parse(read(base + "/out_channel_1.json"));
      assertEquals(2, first.size());
      assertEquals("b", first.get(1).get("payload").asText());

      h.data.setBeamBundleNr(2);
      assertTrue(h.transform.processRow());
      h.transform.batchComplete();
      h.transform.finishBundle();
      assertEquals(0L, h.transform.getErrors());
    }
    assertEquals("c", parse(read(base + "/out_channel_2.json")).get("payload").asText());
    try (FileObject folder = HopVfs.getFileObject(base)) {
      assertEquals(2, folder.getChildren().length);
    }
  }

  /** The last group of a bundle is complete when the bundle ends: it goes to that bundle's file. */
  @Test
  void writesTheLastGroupOfEveryBeamBundle() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.BOTH);
    meta.getKeyFields().add(new JsonEOutputKeyField("grp"));
    try (Harness h =
        new Harness(
            meta,
            rowMeta("grp", "payload"),
            new Object[] {"a", "x"},
            new Object[] {"a", "y"},
            new Object[] {"a", "z"},
            new Object[] {"b", "w"})) {
      when(h.helper.iLogChannel.getLogChannelId()).thenReturn("channel");
      h.data.setBeamContext(true);
      h.data.setBeamBundleNr(1);
      h.helper.pipeline.setEngineBundleNr(1);
      assertTrue(h.transform.init());
      assertTrue(h.transform.processRow());
      assertTrue(h.transform.processRow());
      h.transform.batchComplete();
      h.transform.finishBundle();
      assertEquals(1, h.written.size());

      h.data.setBeamBundleNr(2);
      assertTrue(h.transform.processRow());
      assertTrue(h.transform.processRow());
      h.transform.batchComplete();
      h.transform.finishBundle();
      assertEquals(3, h.written.size());
    }
    JsonNode first = parse(read(base + "/out_channel_1.json"));
    assertEquals("a", first.get("grp").asText());
    assertEquals(2, first.get("rows").size());
    JsonNode second = parse(read(base + "/out_channel_2.json"));
    assertEquals(2, second.size());
    assertEquals("z", second.get(0).get("rows").get("payload").asText());
    assertEquals("w", second.get(1).get("rows").get("payload").asText());
  }

  /**
   * Native Spark marks the transforms of a partition as running in a bundle, also the ones it runs
   * on one partition, but sets no engine bundle number: the file keeps its name, as before.
   */
  @Test
  void onNativeSparkTheFileKeepsItsName() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h =
        new Harness(
            meta, rowMeta("payload"), new Object[] {"a"}, new Object[] {"b"}, new Object[] {"c"})) {
      h.data.setBeamContext(true);
      h.data.setBeamBundleNr(0);
      assertTrue(h.transform.init());
      assertTrue(h.transform.processRow());
      assertTrue(h.transform.processRow());
      h.transform.batchComplete();
      h.transform.finishBundle();
      assertTrue(h.transform.processRow());
      assertFalse(h.transform.processRow());
      assertEquals(0L, h.transform.getErrors());
    }
    JsonNode document = parse(read(base + "/out.json"));
    assertEquals(3, document.size());
    assertEquals("c", document.get(2).get("payload").asText());
    try (FileObject folder = HopVfs.getFileObject(base)) {
      assertEquals(1, folder.getChildren().length);
    }
  }

  @Test
  void theFileNameIsUnchangedOutsideBeam() {
    FileSettings settings = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE).getFileSettings();
    Variables variables = new Variables();
    assertEquals(base + "/out.json", settings.buildFilename(variables, "0", null, "0", false));
    assertEquals(
        base + "/out_id_3.json",
        settings.buildFilename(variables, "0", null, "0", false, true, "_id_3"));
  }

  @Test
  void disposeClosesAFileOpenedAtInitWithNoItems() throws Exception {
    JsonEOutputMeta meta = meta(JsonEOutputMeta.OperationType.WRITE_TO_FILE);
    meta.getFileSettings().setDoNotOpenNewFileInit(false);
    try (Harness h = new Harness(meta, rowMeta("payload"))) {
      assertTrue(h.transform.init());
      assertNotNull(h.data.writer);
      assertEquals(0, h.data.fileItemCount);
      h.transform.dispose();
      assertNull(h.data.writer);
      assertEquals(0L, h.transform.getErrors());
    }
    assertEquals("", read(base + "/out.json"));
  }

  @Test
  void resolvedBlockNameMatchesTheFileAndTheOutputField() throws Exception {
    JsonEOutputMeta regular = meta(JsonEOutputMeta.OperationType.BOTH);
    regular.setJsonBloc("${BLOC}");
    regular.getFileSettings().setFileName(base + "/regular");
    try (Harness h = new Harness(regular, rowMeta("payload"), new Object[] {"x"})) {
      h.transform.setVariable("BLOC", "wrapper");
      h.run();
      assertEquals("wrapper", h.data.realBlocName);
      JsonNode field = parse(h.written.get(0).getString("rows", null));
      JsonNode file = parse(read(base + "/regular.json"));
      assertEquals(field, file);
      assertEquals("x", field.get("wrapper").get("payload").asText());
      assertNull(field.get("${BLOC}"));
    }

    JsonEOutputMeta ndjson = meta(JsonEOutputMeta.OperationType.BOTH);
    ndjson.setJsonBloc("${BLOC}");
    ndjson.setNewlineDelimited(true);
    ndjson.getFileSettings().setFileName(base + "/lines");
    try (Harness h = new Harness(ndjson, rowMeta("payload"), new Object[] {"y"})) {
      h.transform.setVariable("BLOC", "wrapper");
      h.run();
      JsonNode field = parse(h.written.get(0).getString("rows", null));
      List<String> lines = read(base + "/lines.json").lines().toList();
      assertEquals(1, lines.size());
      assertEquals(field, parse(lines.get(0)));
      assertEquals("y", field.get("wrapper").get("payload").asText());
      assertNull(field.get("${BLOC}"));
    }

    JsonEOutputMeta literal = meta(JsonEOutputMeta.OperationType.BOTH);
    literal.setJsonBloc("plain");
    literal.getFileSettings().setFileName(base + "/literal");
    try (Harness h = new Harness(literal, rowMeta("payload"), new Object[] {"z"})) {
      h.run();
      JsonNode field = parse(h.written.get(0).getString("rows", null));
      assertEquals(field, parse(read(base + "/literal.json")));
      assertEquals("z", field.get("plain").get("payload").asText());
    }
  }
}
