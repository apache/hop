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

package org.apache.hop.pipeline.transforms.textfileoutput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.IOUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.compress.CompressionOutputStream;
import org.apache.hop.core.compress.CompressionPluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.apache.hop.utils.TestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mockito;

/** User: Dzmitry Stsiapanau Date: 10/18/13 Time: 2:23 PM */
class TextFileOutputTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final String EMPTY_FILE_NAME = "Empty File";
  private static final String EMPTY_STRING = "";
  private static final Boolean[] BOOL_VALUE_LIST = {false, true};
  private static final String TEXT_FILE_OUTPUT_PREFIX = "textFileOutput";
  private static final String TEXT_FILE_OUTPUT_EXTENSION = ".txt";
  private static final String END_LINE = " endLine ";
  private static final String RESULT_ROWS =
      "\"some data\" \"another data\"\n" + "\"some data2\" \"another data2\"\n";
  private static final String TEST_PREVIOUS_DATA = "testPreviousData\n";

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    PluginRegistry.addPluginType(CompressionPluginType.getInstance());
    PluginRegistry.init();
  }

  class TextFileOutputTestHandler extends TextFileOutput {
    public List<Throwable> errors = new ArrayList<>();
    private Object[] row;

    TextFileOutputTestHandler(
        TransformMeta transformMeta,
        TextFileOutputMeta meta,
        TextFileOutputData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    public void setRow(Object[] row) {
      this.row = row;
    }

    @Override
    public String buildFilename(String filename, boolean ziparchive) {
      return filename;
    }

    @Override
    public Object[] getRow() throws HopException {
      return row;
    }

    @Override
    public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
      // Do Nothing
    }

    @Override
    public void logError(String message) {
      errors.add(new HopException(message));
    }

    @Override
    public void logError(String message, Throwable thr) {
      errors.add(thr);
    }

    @Override
    public void logError(String message, Object... arguments) {
      errors.add(new HopException(message));
    }
  }

  private TransformMockHelper<TextFileOutputMeta, TextFileOutputData> transformMockHelper;
  private TextFileField textFileField =
      new TextFileField(
          "Name",
          2,
          EMPTY_STRING,
          10,
          20,
          EMPTY_STRING,
          EMPTY_STRING,
          EMPTY_STRING,
          EMPTY_STRING,
          "floor");
  private TextFileField textFileField2 =
      new TextFileField(
          "Surname",
          2,
          EMPTY_STRING,
          10,
          20,
          EMPTY_STRING,
          EMPTY_STRING,
          EMPTY_STRING,
          EMPTY_STRING,
          "floor");
  private List<TextFileField> textFileFields =
      new ArrayList<>(List.of(textFileField, textFileField2));
  private Object[] row = {"some data", "another data"};
  private Object[] row2 = {"some data2", "another data2"};
  private List<Object[]> emptyRows = new ArrayList<>();
  private List<Object[]> rows = new ArrayList<>();
  private List<String> contents = new ArrayList<>();
  private TextFileOutput textFileOutput;

  {
    rows.add(row);
    rows.add(row2);

    contents.add(EMPTY_STRING);
    contents.add(EMPTY_STRING);
    contents.add(END_LINE);
    contents.add(END_LINE);
    contents.add(null);
    contents.add(null);
    contents.add(END_LINE);
    contents.add(END_LINE);
    contents.add(RESULT_ROWS);
    contents.add(RESULT_ROWS);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(RESULT_ROWS);
    contents.add(RESULT_ROWS);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(EMPTY_STRING);
    contents.add(TEST_PREVIOUS_DATA);
    contents.add(END_LINE);
    contents.add(TEST_PREVIOUS_DATA + END_LINE);
    contents.add(TEST_PREVIOUS_DATA);
    contents.add(TEST_PREVIOUS_DATA);
    contents.add(END_LINE);
    contents.add(TEST_PREVIOUS_DATA + END_LINE);
    contents.add(RESULT_ROWS);
    contents.add(TEST_PREVIOUS_DATA + RESULT_ROWS);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(TEST_PREVIOUS_DATA + RESULT_ROWS + END_LINE);
    contents.add(RESULT_ROWS);
    contents.add(TEST_PREVIOUS_DATA + RESULT_ROWS);
    contents.add(RESULT_ROWS + END_LINE);
    contents.add(TEST_PREVIOUS_DATA + RESULT_ROWS + END_LINE);
  }

  @BeforeEach
  void setUp() {
    transformMockHelper =
        new TransformMockHelper<>(
            "TEXT FILE OUTPUT TEST", TextFileOutputMeta.class, TextFileOutputData.class);
    Mockito.when(
            transformMockHelper.logChannelFactory.create(
                Mockito.any(), Mockito.any(ILoggingObject.class)))
        .thenReturn(transformMockHelper.iLogChannel);
    Mockito.verify(transformMockHelper.iLogChannel, Mockito.never()).logError(Mockito.anyString());
    Mockito.verify(transformMockHelper.iLogChannel, Mockito.never())
        .logError(Mockito.anyString(), Mockito.any(Object[].class));
    Mockito.verify(transformMockHelper.iLogChannel, Mockito.never())
        .logError(Mockito.anyString(), Mockito.any(Throwable.class));
    Mockito.when(transformMockHelper.pipeline.isRunning()).thenReturn(true);
    Mockito.verify(transformMockHelper.pipeline, Mockito.never()).stopAll();
    Mockito.when(transformMockHelper.iTransformMeta.getSeparator()).thenReturn(" ");
    Mockito.when(transformMockHelper.iTransformMeta.getEnclosure()).thenReturn("\"");
    Mockito.when(transformMockHelper.iTransformMeta.getNewLine()).thenReturn("\n");
    // Mockito.when( transformMockHelper.pipelineMeta.listVariables() ).thenReturn( new String[ 0 ]
    // );

  }

  @AfterEach
  void tearDown() {
    transformMockHelper.cleanUp();
  }

  @Test
  void testCloseFileDataOutIsNullCase() {
    textFileOutput =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            Mockito.mock(TextFileOutputData.class),
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);

    assertNull(textFileOutput.getData().out);
    textFileOutput.closeFile();
  }

  @Test
  void testCloseFileDataOutIsNotNullCase() {
    textFileOutput =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            Mockito.mock(TextFileOutputData.class),
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    textFileOutput.getData().out = Mockito.mock(CompressionOutputStream.class);

    textFileOutput.closeFile();
    assertNull(textFileOutput.getData().out);
  }

  private FileObject createTemplateFile() {
    String path =
        TestUtils.createRamFile(
            getClass().getSimpleName()
                + "/"
                + TEXT_FILE_OUTPUT_PREFIX
                + new Random().nextLong()
                + TEXT_FILE_OUTPUT_EXTENSION,
            new Variables());
    return TestUtils.getFileObject(path, new Variables());
  }

  private FileObject createTemplateFile(String content) throws IOException {
    FileObject f2 = createTemplateFile();
    if (content == null) {
      f2.delete();
    } else {
      try (OutputStreamWriter fw = new OutputStreamWriter(f2.getContent().getOutputStream())) {
        fw.write(content);
      }
    }
    return f2;
  }

  @Test
  void testsIterate() {
    FileObject resultFile = null;
    FileObject contentFile;
    String content = null;
    int i = 0;
    for (Boolean fileExists : BOOL_VALUE_LIST) {
      for (Boolean dataReceived : BOOL_VALUE_LIST) {
        for (Boolean isDoNotOpenNewFileInit : BOOL_VALUE_LIST) {
          for (Boolean endLineExists : BOOL_VALUE_LIST) {
            for (Boolean append : BOOL_VALUE_LIST) {
              try {
                resultFile =
                    helpTestInit(
                        fileExists, dataReceived, isDoNotOpenNewFileInit, endLineExists, append);
                content = (String) contents.toArray()[i++];
                contentFile = createTemplateFile(content);
                if (resultFile.exists()) {
                  assertTrue(
                      IOUtils.contentEquals(
                          resultFile.getContent().getInputStream(),
                          contentFile.getContent().getInputStream()));
                } else {
                  assertFalse(contentFile.exists());
                }
              } catch (Exception e) {
                fail(
                    e.getMessage()
                        + "\n FileExists = "
                        + fileExists
                        + "\n DataReceived = "
                        + dataReceived
                        + "\n isDoNotOpenNewFileInit = "
                        + isDoNotOpenNewFileInit
                        + "\n EndLineExists = "
                        + endLineExists
                        + "\n Append = "
                        + append
                        + "\n Content = "
                        + content
                        + "\n resultFile = "
                        + resultFile);
              }
            }
          }
        }
      }
    }
  }

  /**
   * Tests the RULE#1: If 'Do not create file at start' checkbox is cheked AND 'Add landing line of
   * file' is NOT set AND pipeline does not pass any rows to the file input transform, then NO
   * output file should be created.
   */
  @Test
  void testNoOpenFileCall_IfRule_1() throws Exception {

    TextFileField tfFieldMock = Mockito.mock(TextFileField.class);
    List<TextFileField> mockFields = new ArrayList<>(List.of(tfFieldMock));
    TextFileOutputMeta.FileSettings mockFileSettings =
        Mockito.mock(TextFileOutputMeta.FileSettings.class);
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(mockFileSettings);
    Mockito.when(mockFileSettings.isDoNotOpenNewFileInit()).thenReturn(true);
    Mockito.when(mockFileSettings.getFileName()).thenReturn(EMPTY_FILE_NAME);

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(mockFields);
    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(mockFields);

    textFileOutput =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    TextFileOutput textFileOutputSpy = Mockito.spy(textFileOutput);
    Mockito.doReturn(false)
        .when(textFileOutputSpy)
        .isWriteHeader(TEXT_FILE_OUTPUT_PREFIX + TEXT_FILE_OUTPUT_EXTENSION);
    Mockito.doCallRealMethod().when(textFileOutputSpy).initFileStreamWriter(EMPTY_FILE_NAME);
    Mockito.doNothing().when(textFileOutputSpy).flushOpenFiles(true);

    textFileOutputSpy.init();

    Mockito.when(
            transformMockHelper.iTransformMeta.buildFilename(
                Mockito.anyString(),
                Mockito.anyString(),
                Mockito.any(IVariables.class),
                Mockito.anyInt(),
                Mockito.anyString(),
                Mockito.anyInt(),
                Mockito.anyBoolean(),
                Mockito.anyString(),
                Mockito.anyInt(),
                Mockito.anyBoolean(),
                Mockito.any(TextFileOutputMeta.class)))
        .thenReturn(TEXT_FILE_OUTPUT_PREFIX + TEXT_FILE_OUTPUT_EXTENSION);

    textFileOutputSpy.processRow();
    Mockito.verify(textFileOutputSpy, Mockito.never()).initFileStreamWriter(EMPTY_FILE_NAME);
    Mockito.verify(textFileOutputSpy, Mockito.never()).writeEndedLine();
    Mockito.verify(textFileOutputSpy).setOutputDone();
  }

  private FileObject helpTestInit(
      Boolean fileExists,
      Boolean dataReceived,
      Boolean isDoNotOpenNewFileInit,
      Boolean endLineExists,
      Boolean append)
      throws Exception {
    FileObject f;
    String endLine = null;
    List<Object[]> rows;

    if (fileExists) {
      f = createTemplateFile(TEST_PREVIOUS_DATA);
    } else {
      f = createTemplateFile(null);
    }

    if (dataReceived) {
      rows = this.rows;
    } else {
      rows = this.emptyRows;
    }

    if (endLineExists) {
      endLine = END_LINE;
    }

    List<Throwable> errors =
        doOutput(
            textFileFields,
            rows,
            f.getName().getURI(),
            endLine,
            false,
            isDoNotOpenNewFileInit,
            append);
    if (!errors.isEmpty()) {
      StringBuilder str = new StringBuilder();
      for (Throwable thr : errors) {
        str.append(thr);
      }
      fail(str.toString());
    }

    return f;
  }

  private List<Throwable> doOutput(
      List<TextFileField> textFileFields,
      List<Object[]> rows,
      String pathToFile,
      String endedLine,
      Boolean isHeaderEnabled,
      Boolean isDoNotOpenNewFileInit,
      Boolean append)
      throws HopException {
    TextFileOutputData textFileOutputData = new TextFileOutputData();
    TextFileOutputTestHandler textFileOutputTestHandler =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            textFileOutputData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);

    // init transform meta and process transform meta should be the same in this case
    TextFileOutputMeta.FileSettings fileSettings =
        Mockito.mock(TextFileOutputMeta.FileSettings.class);
    Mockito.when(fileSettings.isDoNotOpenNewFileInit()).thenReturn(isDoNotOpenNewFileInit);
    Mockito.when(fileSettings.isFileAppended()).thenReturn(append);
    Mockito.when(fileSettings.getFileName()).thenReturn(pathToFile);
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(fileSettings);
    Mockito.when(transformMockHelper.iTransformMeta.isHeaderEnabled()).thenReturn(isHeaderEnabled);
    Mockito.when(
            transformMockHelper.iTransformMeta.buildFilename(
                Mockito.anyString(),
                Mockito.anyString(),
                Mockito.any(IVariables.class),
                Mockito.anyInt(),
                Mockito.anyString(),
                Mockito.anyInt(),
                Mockito.anyBoolean(),
                Mockito.anyString(),
                Mockito.anyInt(),
                Mockito.anyBoolean(),
                Mockito.any(TextFileOutputMeta.class)))
        .thenReturn(pathToFile);

    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(textFileFields);

    textFileOutputTestHandler.init();

    // Process rows

    IRowSet rowSet = transformMockHelper.getMockInputRowSet(rows);
    IRowMeta inputRowMeta = Mockito.mock(IRowMeta.class);
    textFileOutputTestHandler.setInputRowMeta(inputRowMeta);

    Mockito.when(rowSet.getRowWait(Mockito.anyInt(), Mockito.any(TimeUnit.class)))
        .thenReturn(rows.isEmpty() ? null : rows.iterator().next());
    Mockito.when(rowSet.getRowMeta()).thenReturn(inputRowMeta);
    Mockito.when(inputRowMeta.clone()).thenReturn(inputRowMeta);

    for (int i = 0; i < textFileFields.size(); i++) {
      String name = textFileFields.get(i).getName();
      ValueMetaString valueMetaString = new ValueMetaString(name);
      Mockito.when(inputRowMeta.getValueMeta(i)).thenReturn(valueMetaString);
      Mockito.when(inputRowMeta.indexOfValue(name)).thenReturn(i);
    }

    textFileOutputTestHandler.addRowSetToInputRowSets(rowSet);
    textFileOutputTestHandler.addRowSetToOutputRowSets(rowSet);

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(endedLine);
    Mockito.when(fileSettings.isFastDump()).thenReturn(true);

    for (Object[] objects : rows) {
      textFileOutputTestHandler.setRow(objects);
      textFileOutputTestHandler.processRow();
    }
    textFileOutputTestHandler.setRow(null);
    textFileOutputTestHandler.processRow();
    textFileOutputTestHandler.dispose();
    return textFileOutputTestHandler.errors;
  }

  @Test
  void containsSeparatorOrEnclosureIsNotUnnecessaryInvoked_SomeFieldsFromMeta() {
    TextFileField field = new TextFileField();
    field.setName("name");
    assertNotInvokedTwice(field);
  }

  @Test
  void containsSeparatorOrEnclosureIsNotUnnecessaryInvoked_AllFieldsFromMeta() {
    assertNotInvokedTwice(null);
  }

  @Test
  void testEndedLineVar() {
    TextFileOutputData data = new TextFileOutputData();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    data.writer = baos;
    TextFileOutputMeta meta = new TextFileOutputMeta();
    meta.setEndedLine("${endvar}");
    meta.setDefault();
    meta.setEncoding(Const.UTF_8);
    transformMockHelper.transformMeta.setTransform(meta);
    TextFileOutput textFileOutput =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            meta,
            data,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    textFileOutput.setVariable("endvar", "this is the end");
    textFileOutput.writeEndedLine();
    assertEquals("this is the end", baos.toString(StandardCharsets.UTF_8));
  }

  private void assertNotInvokedTwice(TextFileField field) {

    TextFileOutputMeta meta = new TextFileOutputMeta();
    meta.setEnclosureForced(false);
    meta.setEnclosureFixDisabled(false);

    TextFileOutputData data = new TextFileOutputData();
    data.binarySeparator = " ".getBytes();
    data.binaryEnclosure = "\"".getBytes();
    data.binaryNewline = "\n".getBytes();

    TextFileOutput transform =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            meta,
            data,
            1,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    data.outputRowMeta = rowMeta;

    data.writer = new ByteArrayOutputStream();

    if (field != null) {
      meta.getOutputFields().clear();
      meta.getOutputFields().add(field);
    }

    transform = Mockito.spy(transform);
    transform.writeHeader();
    Mockito.verify(transform)
        .containsSeparatorOrEnclosure(
            Mockito.any(byte[].class), Mockito.any(byte[].class), Mockito.any(byte[].class));
  }

  /**
   * File Exists=N Flag Set=N Add Header=Y Append=Y Result = File is created, header is written at
   * top of file (this changed by the fix)
   */
  @Test
  void testProcessRule_2() throws Exception {
    String filename = createTemplateFile().toString();

    TextFileField tfFieldMock = Mockito.mock(TextFileField.class);
    List<TextFileField> textFileFields = new ArrayList<>(List.of(tfFieldMock));
    TextFileOutputMeta.FileSettings mockFileSettings =
        Mockito.mock(TextFileOutputMeta.FileSettings.class);
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(mockFileSettings);

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(textFileFields);
    Mockito.when(mockFileSettings.isDoNotOpenNewFileInit()).thenReturn(true);

    Mockito.when(transformMockHelper.iTransformData.getFileStreamsCollection())
        .thenCallRealMethod();
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(mockFileSettings);

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(mockFileSettings.getFileName()).thenReturn(filename);
    Mockito.when(mockFileSettings.isFileAppended()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.isHeaderEnabled()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(textFileFields);
    Mockito.when(mockFileSettings.isDoNotOpenNewFileInit()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.isFileNameInField()).thenReturn(false);
    Mockito.when(mockFileSettings.isAddToResultFiles()).thenReturn(true);

    Object[] rowData = {"data text"};
    textFileOutput =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    ((TextFileOutputTestHandler) textFileOutput).setRow(rowData);
    IRowMeta inputRowMeta = Mockito.mock(IRowMeta.class);

    IValueMeta iValueMeta = Mockito.mock(IValueMeta.class);
    Mockito.when(iValueMeta.getString(Mockito.any())).thenReturn(filename);
    Mockito.when(inputRowMeta.getValueMeta(Mockito.anyInt())).thenReturn(iValueMeta);
    Mockito.when(inputRowMeta.clone()).thenReturn(inputRowMeta);

    textFileOutput.setInputRowMeta(inputRowMeta);

    TextFileOutput textFileOutputSpy = Mockito.spy(textFileOutput);
    Mockito.doCallRealMethod().when(textFileOutputSpy).initFileStreamWriter(filename);
    Mockito.doNothing().when(textFileOutputSpy).writeRow(inputRowMeta, rowData);
    Mockito.doReturn(false).when(textFileOutputSpy).isFileExists(filename);
    Mockito.doReturn(true).when(textFileOutputSpy).isWriteHeader(filename);
    textFileOutputSpy.init();
    Mockito.when(
            transformMockHelper.iTransformMeta.buildFilename(
                filename,
                null,
                textFileOutputSpy,
                0,
                null,
                0,
                false,
                null,
                0,
                true,
                transformMockHelper.iTransformMeta))
        .thenReturn(filename);

    textFileOutputSpy.processRow();
    Mockito.verify(textFileOutputSpy, Mockito.times(1)).writeHeader();
    assertNotNull(textFileOutputSpy.getResultFiles());
    assertEquals(1, textFileOutputSpy.getResultFiles().size());
  }

  /**
   * File Exists=N Flag Set=N Add Header=Y Append=Y Result = File is created, header is written at
   * top of file (this changed by the fix) with file name in stream
   */
  @Test
  void testProcessRule_2FileNameInField() throws Exception {

    String filename = createTemplateFile().toString();

    TextFileField tfFieldMock = Mockito.mock(TextFileField.class);
    List<TextFileField> textFileFields = new ArrayList<>(List.of(tfFieldMock));
    TextFileOutputMeta.FileSettings mockFileSettings =
        Mockito.mock(TextFileOutputMeta.FileSettings.class);
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(mockFileSettings);

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(textFileFields);
    Mockito.when(mockFileSettings.isDoNotOpenNewFileInit()).thenReturn(true);

    Mockito.when(transformMockHelper.iTransformData.getFileStreamsCollection())
        .thenCallRealMethod();

    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(EMPTY_STRING);
    Mockito.when(mockFileSettings.getFileName()).thenReturn(filename);
    Mockito.when(mockFileSettings.isFileAppended()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.isHeaderEnabled()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(textFileFields);
    Mockito.when(mockFileSettings.isDoNotOpenNewFileInit()).thenReturn(true);
    Mockito.when(mockFileSettings.isAddToResultFiles()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.isFileNameInField()).thenReturn(true);

    Object[] rowData = {"data text"};
    textFileOutput =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    ((TextFileOutputTestHandler) textFileOutput).setRow(rowData);
    IRowMeta inputRowMeta = Mockito.mock(IRowMeta.class);

    IValueMeta iValueMeta = Mockito.mock(IValueMeta.class);
    Mockito.when(iValueMeta.getString(Mockito.any())).thenReturn(filename);
    Mockito.when(inputRowMeta.getValueMeta(Mockito.anyInt())).thenReturn(iValueMeta);
    Mockito.when(inputRowMeta.clone()).thenReturn(inputRowMeta);

    textFileOutput.setInputRowMeta(inputRowMeta);

    TextFileOutput textFileOutputSpy = Mockito.spy(textFileOutput);
    Mockito.doCallRealMethod().when(textFileOutputSpy).initFileStreamWriter(filename);
    Mockito.doReturn(false).when(textFileOutputSpy).isFileExists(filename);
    Mockito.doReturn(true).when(textFileOutputSpy).isWriteHeader(filename);
    Mockito.doNothing().when(textFileOutputSpy).writeRow(inputRowMeta, rowData);
    textFileOutputSpy.init();
    Mockito.when(
            transformMockHelper.iTransformMeta.buildFilename(
                filename,
                null,
                textFileOutputSpy,
                0,
                null,
                0,
                false,
                null,
                0,
                true,
                transformMockHelper.iTransformMeta))
        .thenReturn(TEXT_FILE_OUTPUT_PREFIX + TEXT_FILE_OUTPUT_EXTENSION);

    textFileOutputSpy.processRow();
    Mockito.verify(textFileOutputSpy, Mockito.times(1)).writeHeader();
    assertNotNull(textFileOutputSpy.getResultFiles());
    assertEquals(1, textFileOutputSpy.getResultFiles().size());
  }

  /**
   * When the file is created at pipeline start ('Do not create file at start' unchecked) and the
   * header is enabled, the header must still be written even when no rows are received. Without the
   * fix this produced an empty file with no header. With the transform's fields configured, the
   * header columns come from those fields - exactly as they would for a regular row.
   */
  @Test
  void testHeaderWrittenForEmptyFileCreatedAtStart_configuredFields() throws Exception {
    assertEquals("Name Surname\n", writeHeaderOnlyFileWithoutRows(textFileFields));
  }

  /**
   * Same as above but with no fields configured on the transform: the header columns are taken from
   * the incoming stream metadata (resolved from the previous transform when no rows flow), again
   * mirroring the regular-row code path.
   */
  @Test
  void testHeaderWrittenForEmptyFileCreatedAtStart_allStreamFields() throws Exception {
    assertEquals("Name Surname\n", writeHeaderOnlyFileWithoutRows(new ArrayList<>()));
  }

  /**
   * Runs a TextFileOutput with the header enabled, the file created at pipeline start and zero
   * rows, then returns the resulting file content. The incoming stream always carries the
   * Name/Surname fields; {@code outputFields} controls whether those columns are explicitly
   * configured on the transform or left empty (write all stream fields).
   */
  private String writeHeaderOnlyFileWithoutRows(List<TextFileField> outputFields) throws Exception {
    FileObject file = createTemplateFile(null); // file does not exist yet
    String pathToFile = file.getName().getURI();

    TextFileOutputData textFileOutputData = new TextFileOutputData();
    TextFileOutputTestHandler handler =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            textFileOutputData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);

    TextFileOutputMeta.FileSettings fileSettings =
        Mockito.mock(TextFileOutputMeta.FileSettings.class);
    Mockito.when(fileSettings.isDoNotOpenNewFileInit()).thenReturn(false); // create file at start
    Mockito.when(fileSettings.isFileAppended()).thenReturn(false);
    Mockito.when(fileSettings.getFileName()).thenReturn(pathToFile);
    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings()).thenReturn(fileSettings);
    Mockito.when(transformMockHelper.iTransformMeta.isHeaderEnabled()).thenReturn(true);
    Mockito.when(transformMockHelper.iTransformMeta.getEndedLine()).thenReturn(null);
    Mockito.when(transformMockHelper.iTransformMeta.getOutputFields()).thenReturn(outputFields);

    // With zero rows the output row metadata is resolved from the previous transform's fields,
    // just like getInputRowMeta() would supply it once the first row arrives.
    IRowMeta prevFields = Mockito.mock(IRowMeta.class);
    for (int i = 0; i < textFileFields.size(); i++) {
      String name = textFileFields.get(i).getName();
      Mockito.when(prevFields.searchValueMeta(name)).thenReturn(new ValueMetaString(name));
      Mockito.when(prevFields.getValueMeta(i)).thenReturn(new ValueMetaString(name));
      Mockito.when(prevFields.indexOfValue(name)).thenReturn(i);
    }
    Mockito.when(prevFields.size()).thenReturn(textFileFields.size());
    Mockito.when(
            transformMockHelper.pipelineMeta.getPrevTransformFields(
                Mockito.any(IVariables.class), Mockito.any(TransformMeta.class)))
        .thenReturn(prevFields);

    handler.init();
    handler.setRow(null); // no rows received
    handler.processRow();
    handler.dispose();

    assertTrue(handler.errors.isEmpty(), handler.errors.toString());
    assertTrue(file.exists());
    return IOUtils.toString(file.getContent().getInputStream(), StandardCharsets.UTF_8);
  }

  @Test
  void doNotRightPadFieldsSkipsTrailingSpaces() throws Exception {
    assertEquals("abc       ", writeStringField("abc", 10, false, false));
    assertEquals("abc       ", writeStringField("abc", 10, false, true));
    assertEquals("abc", writeStringField("abc", 10, true, false));
    // Right pad fields wins when both options are selected.
    assertEquals("abc       ", writeStringField("abc", 10, true, true));
    assertEquals("abcdefghij", writeStringField("abcdefghijklmnop", 10, false, false));
    assertEquals("abcdefghij", writeStringField("abcdefghijklmnop", 10, true, true));
  }

  @Test
  void enclosesVectorWhenValueContainsSeparator() throws Exception {
    // Vector's canonical form embeds commas; quoting is required for CSV round trip (#9286).
    assertEquals(
        "a,\"[0.1,0.2,0.3]\"",
        writeIdAndRenderedField(",", IValueMeta.TYPE_VECTOR, "[0.1,0.2,0.3]", false));
  }

  @Test
  void doesNotEncloseVectorWhenSeparatorIsAbsentFromValue() throws Exception {
    assertEquals(
        "a;[0.1,0.2,0.3]",
        writeIdAndRenderedField(";", IValueMeta.TYPE_VECTOR, "[0.1,0.2,0.3]", false));
  }

  @Test
  void enclosureFixDisabledSkipsQuotingVectorWithSeparator() throws Exception {
    assertEquals(
        "a,[0.1,0.2,0.3]",
        writeIdAndRenderedField(",", IValueMeta.TYPE_VECTOR, "[0.1,0.2,0.3]", true));
  }

  @Test
  void stillEnclosesStringWhenValueContainsSeparator() throws Exception {
    assertEquals(
        "a,\"hello,world\"",
        writeIdAndRenderedField(",", IValueMeta.TYPE_STRING, "hello,world", false));
  }

  @Test
  void doesNotEncloseNumberWhenFormattedValueContainsSeparator() throws Exception {
    // Number/Date/JSON/Binary must keep pre-#9286 output (no auto-quote on separator).
    assertEquals(
        "a,1,234.50", writeIdAndRenderedField(",", IValueMeta.TYPE_NUMBER, "1,234.50", false));
  }

  @Test
  void doesNotEncloseDateWhenFormattedValueContainsSeparator() throws Exception {
    assertEquals(
        "a,Jan 1, 1970", writeIdAndRenderedField(",", IValueMeta.TYPE_DATE, "Jan 1, 1970", false));
  }

  @Test
  void doesNotEncloseJsonWhenValueContainsEnclosure() throws Exception {
    assertEquals(
        "a;{\"a\" : 1}", writeIdAndRenderedField(";", IValueMeta.TYPE_JSON, "{\"a\" : 1}", false));
  }

  @Test
  void doesNotEncloseBinaryWhenValueContainsEnclosure() throws Exception {
    assertEquals(
        "a;bin\"ary", writeIdAndRenderedField(";", IValueMeta.TYPE_BINARY, "bin\"ary", false));
  }

  /**
   * Writes {@code id} as a String and a second field whose value meta reports {@code fieldType} and
   * whose {@code getBinaryString} returns {@code rendered} — the write path Vector (and others)
   * take once formatting is done.
   */
  private String writeIdAndRenderedField(
      String separator, int fieldType, String rendered, boolean enclosureFixDisabled)
      throws Exception {
    TextFileOutputMeta meta = new TextFileOutputMeta();
    meta.setEncoding(Const.UTF_8);
    meta.setSeparator(separator);
    meta.setEnclosure("\"");
    meta.setEnclosureForced(false);
    meta.setEnclosureFixDisabled(enclosureFixDisabled);
    meta.getFileSettings().setDoNotPadFields(false);
    meta.getFileSettings().setPadded(false);

    TextFileOutputData data = new TextFileOutputData();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    data.writer = baos;
    data.binarySeparator = separator.getBytes(StandardCharsets.UTF_8);
    data.binaryEnclosure = "\"".getBytes(StandardCharsets.UTF_8);
    data.binaryNewline = "\n".getBytes(StandardCharsets.UTF_8);

    IValueMeta renderedMeta =
        new ValueMetaBase("field", fieldType) {
          @Override
          public byte[] getBinaryString(Object object) {
            return object == null ? null : object.toString().getBytes(StandardCharsets.UTF_8);
          }

          @Override
          public boolean isNull(Object object) {
            return object == null;
          }
        };

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("id"));
    rowMeta.addValueMeta(renderedMeta);

    TextFileOutput transform =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            meta,
            data,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    transform.writeRow(rowMeta, new Object[] {"a", rendered});
    String written = baos.toString(StandardCharsets.UTF_8);
    assertTrue(written.endsWith("\n"), written);
    return written.substring(0, written.length() - 1);
  }

  private String writeStringField(String value, int length, boolean doNotPad, boolean rightPad)
      throws Exception {
    TextFileOutputMeta meta = new TextFileOutputMeta();
    meta.setEncoding(Const.UTF_8);
    meta.setSeparator("");
    meta.setEnclosure("");
    meta.setEnclosureForced(false);
    meta.setEnclosureFixDisabled(true);
    meta.getFileSettings().setDoNotPadFields(doNotPad);
    meta.getFileSettings().setPadded(rightPad);

    TextFileOutputData data = new TextFileOutputData();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    data.writer = baos;
    data.binarySeparator = new byte[0];
    data.binaryEnclosure = new byte[0];
    data.binaryNewline = "\n".getBytes(StandardCharsets.UTF_8);

    ValueMetaString valueMeta = new ValueMetaString("name");
    valueMeta.setLength(length);
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(valueMeta);

    TextFileOutput transform =
        new TextFileOutput(
            transformMockHelper.transformMeta,
            meta,
            data,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
    transform.writeRow(rowMeta, new Object[] {value});
    String written = baos.toString(StandardCharsets.UTF_8);
    assertTrue(written.endsWith("\n"), written);
    return written.substring(0, written.length() - 1);
  }

  @Test
  void testFastDumpDisableStreamEncodeTest() throws Exception {

    String testString = "ÖÜä";
    String inputEncode = Const.UTF_8;
    String outputEncode = "Windows-1252";
    Object[] rows = {testString.getBytes(inputEncode)};

    IValueMeta iValueMeta = ValueMetaFactory.createValueMeta("test", IValueMeta.TYPE_STRING);
    iValueMeta.setStringEncoding(inputEncode);
    iValueMeta.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
    iValueMeta.setStorageMetadata(new ValueMetaString());

    TextFileOutputData data = new TextFileOutputData();
    data.binarySeparator = " ".getBytes();
    data.binaryEnclosure = "\"".getBytes();
    data.binaryNewline = "\n".getBytes();

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(iValueMeta);

    textFileOutput =
        new TextFileOutputTestHandler(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            data,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);

    Mockito.when(transformMockHelper.iTransformMeta.getFileSettings())
        .thenReturn(new TextFileOutputMeta.FileSettings());
    Mockito.doReturn(outputEncode).when(transformMockHelper.iTransformMeta).getEncoding();
    textFileOutput.getData().writer = Mockito.mock(BufferedOutputStream.class);

    textFileOutput.writeRow(rowMeta, rows);
    Mockito.verify(textFileOutput.getData().writer).write(testString.getBytes(outputEncode));
  }

  private TextFileOutput lettersWriter(TextFileOutputData data) {
    TextFileOutputMeta meta = new TextFileOutputMeta();
    meta.setDefault();
    meta.getFileSettings().setExtension("txt");
    return new TextFileOutput(
        transformMockHelper.transformMeta,
        meta,
        data,
        0,
        transformMockHelper.pipelineMeta,
        transformMockHelper.pipeline);
  }

  /** Native Spark runs a transform once, on one partition: it keeps the file name it was given. */
  @Test
  void aTransformInBundlesThatIsNoParallelCopyKeepsItsFileName() {
    TextFileOutputData data = new TextFileOutputData();
    data.setBundled(true);
    data.setBundleNr(0);
    assertEquals("/out/letters.txt", lettersWriter(data).buildFilename("/out/letters", false));
  }

  /** Beam, and native Spark on every partition, run copies at the same time: a file each. */
  @Test
  void aParallelCopyAddsItsIdAndBundleToItsFileName() {
    transformMockHelper.pipeline.setEngineBundleNr(2);
    TextFileOutputData data = new TextFileOutputData();
    data.setBundled(true);
    data.setBundleNr(2);
    TextFileOutput writer = lettersWriter(data);
    assertEquals(
        "/out/letters_" + writer.getLogChannelId() + "_2.txt",
        writer.buildFilename("/out/letters", false));
  }
}
