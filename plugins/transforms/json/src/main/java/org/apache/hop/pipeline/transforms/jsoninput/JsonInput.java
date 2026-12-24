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

package org.apache.hop.pipeline.transforms.jsoninput;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.io.CountingInputStream;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageFileIoEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoPathSyntax;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.file.BaseFileInputTransform;
import org.apache.hop.pipeline.transforms.file.IBaseFileInputReader;
import org.apache.hop.pipeline.transforms.jsoninput.exception.JsonInputException;
import org.apache.hop.pipeline.transforms.jsoninput.reader.FastJsonReader;
import org.apache.hop.pipeline.transforms.jsoninput.reader.InputsReader;
import org.apache.hop.pipeline.transforms.jsoninput.reader.RowOutputConverter;

/**
 * Read Json files, parse them and convert them to rows and writes these to one or more output
 * streams.
 */
public class JsonInput extends BaseFileInputTransform<JsonInputMeta, JsonInputData> {
  private static final Class<?> PKG = JsonInputMeta.class;
  private static final String CONST_JSON_INPUT_LOG_IS_NOT_A_FILE = "JsonInput.Log.IsNotAFile";

  private RowOutputConverter rowOutputConverter;

  /** for replacing null inputs */
  private static final byte[] EMPTY_JSON = "{}".getBytes();

  /** for replacing null inputs when input value is JsonNode */
  private static final JsonNode EMPTY_OBJECT_NODE = JsonNodeFactory.instance.objectNode();

  private boolean isProcessingJson;

  public JsonInput(
      TransformMeta transformMeta,
      JsonInputMeta meta,
      JsonInputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.json.input_from_fields", meta.isInFields());
    attributes.put("hop.json.source_is_file", meta.getIsAFile());
    attributes.put(
        "hop.json.field_count",
        (long) (meta.getInputFields() == null ? 0 : meta.getInputFields().size()));
    attributes.put("hop.json.row_limit", meta.getRowLimit());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (!super.init()) {
      return false;
    }
    data.rownr = 1L;
    data.nrInputFields = meta.getInputFields().size();
    data.repeatedFields = new BitSet(data.nrInputFields);
    // Take care of variable substitution
    for (int i = 0; i < data.nrInputFields; i++) {
      JsonInputField field = meta.getInputFields().get(i);
      if (field.isRepeated()) {
        data.repeatedFields.set(i);
      }
    }
    try {
      // Init a new JSON reader
      createReader();
    } catch (HopException e) {
      incrementErrors();
      logError(e.getMessage());
      return false;
    }
    return true;
  }

  @Override
  public boolean processRow() throws HopException {
    beginProcessRowIteration();
    try {
      if (!writeOutputRowIfPossible(getOneOutputRow())) {
        return false;
      }
    } catch (JsonInputException e) {
      if (!handleJsonInputExceptionInProcessRow()) {
        return false;
      }
    } catch (Exception e) {
      if (!handleUnexpectedExceptionInProcessRow(e)) {
        return false;
      }
    }
    return true;
  }

  private void beginProcessRowIteration() throws HopException {
    if (first) {
      first = false;
      prepareToRowProcessing(false);
    } else if (data.indexSourceField == -1 && data.inputRowMeta != null) {
      data.readrow = getRow();
      if (data.readrow != null) {
        throw new HopValueException(
            BaseMessages.getString(PKG, "JsonInput.Log.ReceivingMultiRows"));
      }
    }
  }

  private boolean writeOutputRowIfPossible(Object[] outRow) throws HopException {
    if (outRow == null) {
      setOutputDone();
      return false;
    }
    if (isRowLevel()) {
      logRowlevel(
          BaseMessages.getString(
              PKG, "JsonInput.Log.ReadRow", data.outputRowMeta.getString(outRow)));
    }
    incrementLinesInput();
    data.rownr++;
    putRow(data.outputRowMeta, outRow);
    if (meta.getRowLimit() > 0 && data.rownr > meta.getRowLimit()) {
      setOutputDone();
      return false;
    }
    return true;
  }

  private boolean handleJsonInputExceptionInProcessRow() {
    if (!getTransformMeta().isDoingErrorHandling()) {
      stopErrorExecution();
      return false;
    }
    return true;
  }

  /**
   * @return false if execution must stop
   */
  private boolean handleUnexpectedExceptionInProcessRow(Exception e) {
    logError(BaseMessages.getString(PKG, "JsonInput.ErrorInTransformRunning", e.getMessage()));
    if (getTransformMeta().isDoingErrorHandling()) {
      sendErrorRow(e.toString());
      return true;
    }
    incrementErrors();
    stopErrorExecution();
    return false;
  }

  private void stopErrorExecution() {
    stopAll();
    setOutputDone();
  }

  @Override
  protected void prepareToRowProcessing(boolean errorIgnored) throws HopException {
    data.readrow = getRow();
    data.inputRowMeta = getInputRowMeta();
    if (!meta.isInFields() && data.inputRowMeta == null) {
      data.outputRowMeta = new RowMeta();
      if (data.files == null) {
        // Resolve the file list here: the reader below only does it while iterating, which is too
        // late to tell whether there are any files at all.
        data.files = meta.getFileInputList(this);
      }
      if (!meta.isDoNotFailIfNoFile() && data.files.nrOfFiles() == 0) {
        String errMsg = BaseMessages.getString(PKG, "JsonInput.Log.NoFiles");
        logError(errMsg);
        inputError(errMsg);
      }
    } else {
      if (data.inputRowMeta == null) {
        data.hasFirstRow = false;
        return;
      }
      data.hasFirstRow = true;
      data.outputRowMeta = data.inputRowMeta.clone();

      // cache the position of the field
      if (meta.isInFields() && !StringUtil.isEmpty(meta.getFieldValue())) {
        data.indexSourceField = getInputRowMeta().indexOfValue(meta.getFieldValue());
        if (data.indexSourceField < 0) {
          logError(
              BaseMessages.getString(PKG, "JsonInput.Log.ErrorFindingField", meta.getFieldValue()));
          throw new HopException(
              BaseMessages.getString(
                  PKG, "JsonInput.Exception.CouldnotFindField", meta.getFieldValue()));
        }
      }

      // if RemoveSourceField option is set, we remove the source field from the output meta
      if (meta.isRemoveSourceField() && data.indexSourceField >= 0) {
        data.outputRowMeta.removeValueMeta(data.indexSourceField);
        // Get total previous fields minus one since we remove source field
        data.totalpreviousfields = data.inputRowMeta.size() - 1;
      } else {
        // Get total previous fields
        data.totalpreviousfields = data.inputRowMeta.size();
      }
    }
    meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

    // Create convert meta-data objects that will contain Date & Number formatters
    data.convertRowMeta = ValueMetaFactory.createParseRowMeta(data.outputRowMeta);

    // behave differently if the incoming value is JsonNode or String
    if (data.inputRowMeta != null
        && data.inputRowMeta.getValueMeta(data.indexSourceField) != null
        && data.inputRowMeta.getValueMeta(data.indexSourceField).isJson()) {
      // JsonNode
      //
      data.jsonInputs =
          new InputsReader(this, meta, data, new InputErrorHandler()).jsonFieldIterator();
      data.inputs = null;
      isProcessingJson = true;
    } else {
      // String
      //
      data.inputs = new InputsReader(this, meta, data, new InputErrorHandler()).iterator();
      data.jsonInputs = null;
      isProcessingJson = false;
    }

    data.readerRowSet = new QueueRowSet();
    data.readerRowSet.setDone();
    this.rowOutputConverter = new RowOutputConverter(getLogChannel());
  }

  private void addFileToResultFilesname(FileObject file) {
    if (meta.addResultFile()) {
      // Add this to the result file names...
      ResultFile resultFile =
          new ResultFile(
              ResultFile.FILE_TYPE_GENERAL, file, getPipelineMeta().getName(), getTransformName());
      resultFile.setComment(BaseMessages.getString(PKG, "JsonInput.Log.FileAddedResult"));
      addResultFile(resultFile);
    }
  }

  public boolean onNewFile(FileObject file) throws FileSystemException {
    if (file == null) {
      String errMsg = BaseMessages.getString(PKG, CONST_JSON_INPUT_LOG_IS_NOT_A_FILE, "null");
      logError(errMsg);
      inputError(errMsg);
      return false;
    } else if (!file.exists()) {
      if (meta.isDoNotFailIfNoFile()) {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, CONST_JSON_INPUT_LOG_IS_NOT_A_FILE, file.getName().getFriendlyURI()));
        }
        // Skip this missing file; InputsReader will advance to the next one.
        data.skipEmptyFile = true;
        return false;
      }
      String errMsg =
          BaseMessages.getString(
              PKG, CONST_JSON_INPUT_LOG_IS_NOT_A_FILE, file.getName().getFriendlyURI());
      logError(errMsg);
      inputError(errMsg);
      return false;
    }

    if (file.getContent().getSize() == 0 && meta.isIgnoringEmptyFile()) {
      logBasic(BaseMessages.getString(PKG, "JsonInput.Error.FileSizeZero", "" + file.getName()));
      // Skip opening/parsing this file; InputsReader will advance to the next file.
      data.skipEmptyFile = true;
      return false;
    }
    if (hasAdditionalFileFields()) {
      fillFileAdditionalFields(data, file);
    }
    if (file.getContent().getSize() == 0) {
      logError(BaseMessages.getString(PKG, "JsonInput.Error.FileSizeZero", "" + file.getName()));
      incrementErrors();
      return false;
    }
    return true;
  }

  @Override
  protected void fillFileAdditionalFields(JsonInputData data, FileObject file)
      throws FileSystemException {
    super.fillFileAdditionalFields(data, file);
    data.filename = HopVfs.getFilename(file);
    data.filenr++;
    if (isDetailed()) {
      logDetailed(BaseMessages.getString(PKG, "JsonInput.Log.OpeningFile", file.toString()));
    }
    addFileToResultFilesname(file);
  }

  private void parseNextInputToRowSet(InputStream input) throws HopException {
    // Large pushback buffer: some streams pre-read; avoids buffer overflow on unread(1).
    try (PushbackInputStream pb = new PushbackInputStream(input, 8192)) {
      if (meta.isIgnoringEmptyFile()) {
        int first = pb.read();
        if (first < 0) {
          // Empty input while ignoring empty files: a file is skipped without any output row, a
          // field value keeps the incoming row with null values.
          data.readerRowSet = isReadingFiles() ? emptyRowSet() : data.jsonReader.emptyFieldRowSet();
          return;
        }
        pb.unread(first);
        input = pb;
      }
      data.readerRowSet = data.jsonReader.parseStringValue(input);
    } catch (HopException ke) {
      logInputError(ke);
      throw new JsonInputException(ke);
    } catch (Exception e) {
      logInputError(e);
      throw new JsonInputException(e);
    }
  }

  /** Are we reading the JSON from files (file list or file names in a field)? */
  private boolean isReadingFiles() {
    return !meta.isInFields() || meta.getIsAFile();
  }

  /** A finished row set without any rows: nothing gets written for this input. */
  private IRowSet emptyRowSet() {
    IRowSet rowSet = new QueueRowSet();
    rowSet.setDone();
    return rowSet;
  }

  private void parseNextJsonToRowSet(JsonNode node) throws HopException {
    try {
      data.readerRowSet = data.jsonReader.parseJsonNodeValue(node);
    } catch (Exception e) {
      logInputError(e);
      throw new JsonInputException(e);
    }
  }

  private void logInputError(HopException e) {
    logError(e.getLocalizedMessage(), e);
    inputError(e.getLocalizedMessage());
  }

  private void logInputError(Exception e) {
    String errMsg =
        (!meta.isInFields() || meta.getIsAFile())
            ? BaseMessages.getString(PKG, "JsonReader.Error.ParsingFile", data.filename)
            : BaseMessages.getString(
                PKG, "JsonReader.Error.ParsingString", data.readrow[data.indexSourceField]);
    logError(errMsg, e);
    inputError(errMsg);
  }

  private void incrementErrors() {
    setErrors(getErrors() + 1);
  }

  private void inputError(String errorMsg) {
    if (getTransformMeta().isDoingErrorHandling()) {
      sendErrorRow(errorMsg);
    } else {
      incrementErrors();
    }
  }

  @Override
  public boolean failAfterBadFile(String errorMsg, boolean errorIgnored, boolean skipBadFiles) {
    // Always simply fail on error
    return true;
  }

  private class InputErrorHandler implements InputsReader.ErrorHandler {
    @Override
    public void error(Exception e) {
      logError(BaseMessages.getString(PKG, "JsonInput.Log.UnexpectedError", e.toString()));
      setErrors(getErrors() + 1);
    }

    @Override
    public void fileOpenError(FileObject file, FileSystemException e) {
      String msg =
          BaseMessages.getString(
              PKG,
              "JsonInput.Log.UnableToOpenFile",
              "" + data.filenr,
              file.toString(),
              e.toString());
      logError(msg);
      inputError(msg);
    }

    @Override
    public void fileCloseError(FileObject file, FileSystemException e) {
      error(e);
    }
  }

  /** Paths and types configured for JSON file reads (not the transform output row). */
  private FileIoContentSchema jsonFileReadContentSchema() {
    if (meta.getInputFields() == null || meta.getInputFields().isEmpty()) {
      return null;
    }
    List<FileIoTabularColumn> cols = new ArrayList<>();
    for (JsonInputField f : meta.getInputFields()) {
      cols.add(
          new FileIoTabularColumn(
              f.getName(),
              f.getTypeDesc(),
              f.getLength(),
              f.getPrecision(),
              f.getPath(),
              FileIoPathSyntax.JSON_PATH,
              f.isRepeated()));
    }
    return FileIoContentSchema.tabularWithMergedTree("json", cols);
  }

  /** get final row for output */
  private Object[] getOneOutputRow() throws HopException, IOException {
    if (meta.isInFields() && !data.hasFirstRow) {
      return null;
    }
    Object[] rawReaderRow = null;

    if (isProcessingJson) {
      // If the incoming field is a JsonNode, don't do conversion,
      // just get the value at the path specified by the user
      while ((rawReaderRow = data.readerRowSet.getRow()) == null) {
        if (data.jsonInputs.hasNext() && data.readerRowSet.isDone()) {
          JsonNode nextNode = data.jsonInputs.next();

          if (nextNode != null) {
            parseNextJsonToRowSet(nextNode);
          } else {
            parseNextJsonToRowSet(EMPTY_OBJECT_NODE);
          }

        } else {
          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "JsonInput.Log.FinishedProcessing"));
          }
          return null;
        }
      }
    } else {
      while ((rawReaderRow = data.readerRowSet.getRow()) == null) {
        if (data.inputs.hasNext() && data.readerRowSet.isDone()) {
          InputStream nextIn = data.inputs.next();
          if (nextIn != null) {
            CountingInputStream countingIn = new CountingInputStream(nextIn);
            try (countingIn) {
              parseNextInputToRowSet(countingIn);
            } finally {
              long bytesRead = countingIn.getCount();
              addDataVolumeIn(bytesRead);
              if (data.file != null && bytesRead > 0 && LineageSinkRoutes.isEnabled(this)) {
                try {
                  LineageFileIoEmitter.emitTransformFileIo(
                      this,
                      FileIoOperation.READ,
                      data.file,
                      null,
                      bytesRead,
                      true,
                      null,
                      jsonFileReadContentSchema());
                } catch (Exception ignored) {
                  // optional lineage
                }
              }
              BaseTransform.closeQuietly(countingIn);
            }
          } else if (data.skipEmptyFile) {
            // The last file(s) in the list were empty and are ignored: emit nothing for them.
            data.skipEmptyFile = false;
            data.readerRowSet = emptyRowSet();
          } else {
            // Null stream (e.g. null field, iterator error path): do not parse "{}" when ignoring
            // empty input — that would still run JSONPath and fail if paths are missing.
            if (meta.isIgnoringEmptyFile()) {
              data.readerRowSet = data.jsonReader.emptyFieldRowSet();
            } else {
              parseNextInputToRowSet(new ByteArrayInputStream(EMPTY_JSON));
            }
          }
        } else {
          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "JsonInput.Log.FinishedProcessing"));
          }
          return null;
        }
      }
    }
    Object[] outputRow = rowOutputConverter.getRow(buildBaseOutputRow(), rawReaderRow, data);
    addExtraFields(outputRow, data);
    return outputRow;
  }

  private void sendErrorRow(String errorMsg) {
    try {
      // same error as before
      String defaultErrCode = "JsonInput001";
      if (data.readrow != null) {
        putError(
            getInputRowMeta(), data.readrow, 1, errorMsg, meta.getFieldValue(), defaultErrCode);
      } else {
        // when no input only error fields are recognized
        putError(new RowMeta(), new Object[0], 1, errorMsg, null, defaultErrCode);
      }
    } catch (HopTransformException e) {
      logError(e.getLocalizedMessage(), e);
    }
  }

  private boolean hasAdditionalFileFields() {
    return data.file != null;
  }

  /** allocates out row */
  private Object[] buildBaseOutputRow() {
    Object[] outputRowData;
    if (data.readrow != null) {
      if (meta.isRemoveSourceField() && data.indexSourceField > -1) {
        // skip the source field in the output array
        int sz = data.readrow.length;
        outputRowData = RowDataUtil.allocateRowData(data.outputRowMeta.size());
        int ii = 0;
        for (int i = 0; i < sz; i++) {
          if (i != data.indexSourceField) {
            outputRowData[ii++] = data.readrow[i];
          }
        }
      } else {
        outputRowData = RowDataUtil.createResizedCopy(data.readrow, data.outputRowMeta.size());
      }
    } else {
      outputRowData = RowDataUtil.allocateRowData(data.outputRowMeta.size());
    }
    return outputRowData;
  }

  // should be refactored
  private void addExtraFields(Object[] outputRowData, JsonInputData data) {
    int rowIndex = data.totalpreviousfields + data.nrInputFields;

    // See if we need to add the filename to the row...
    if (meta.includeFilename() && !Utils.isEmpty(meta.getFilenameField())) {
      outputRowData[rowIndex++] = data.filename;
    }
    // See if we need to add the row number to the row...
    if (meta.includeRowNumber() && !Utils.isEmpty(meta.getRowNumberField())) {
      outputRowData[rowIndex++] = data.rownr;
    }
    // Possibly add short filename...
    if (!Utils.isEmpty(meta.getShortFileNameField())) {
      outputRowData[rowIndex++] = data.shortFilename;
    }
    // Add Extension
    if (!Utils.isEmpty(meta.getExtensionField())) {
      outputRowData[rowIndex++] = data.extension;
    }
    // add path
    if (!Utils.isEmpty(meta.getPathField())) {
      outputRowData[rowIndex++] = data.path;
    }
    // Add Size
    if (!Utils.isEmpty(meta.getSizeField())) {
      outputRowData[rowIndex++] = data.size;
    }
    // add Hidden
    if (!Utils.isEmpty(meta.isHiddenField())) {
      outputRowData[rowIndex++] = data.hidden;
    }
    // Add modification date
    if (meta.getLastModificationDateField() != null
        && !meta.getLastModificationDateField().isEmpty()) {
      outputRowData[rowIndex++] = data.lastModificationDateTime;
    }
    // Add Uri
    if (!Utils.isEmpty(meta.getUriField())) {
      outputRowData[rowIndex++] = data.uriName;
    }
    // Add RootUri
    if (!Utils.isEmpty(meta.getRootUriField())) {
      outputRowData[rowIndex] = data.rootUriName;
    }
  }

  private void createReader() throws HopException {
    // provide reader input fields with real path
    // Need to have this run before we create the FastJsonReader, so we can use resolve JSON paths
    JsonInputField[] inputFields = new JsonInputField[data.nrInputFields];
    for (int i = 0; i < data.nrInputFields; i++) {
      JsonInputField field = new JsonInputField(meta.getInputFields().get(i));
      if (meta.isResolveJsonPaths()) {
        field.setPath(resolve(field.getPath()));
      }
      inputFields[i] = field;
    }
    // Instead of putting in the meta.inputFields, we put in our json path resolved input fields
    data.jsonReader =
        new FastJsonReader(inputFields, meta.isDefaultPathLeafToNull(), getLogChannel());
    data.jsonReader.setIgnoreMissingPath(meta.isIgnoringMissingPath());
  }

  @Override
  public void dispose() {
    if (data.file != null) {
      closeQuietly(data.file);
    }
    data.inputs = null;
    data.jsonReader = null;
    data.readerRowSet = null;
    data.repeatedFields = null;
    super.dispose();
  }

  /**
   * Only to comply with super, does nothing good.
   *
   * @throws NotImplementedException everytime
   */
  @Override
  protected IBaseFileInputReader createReader(
      JsonInputMeta meta, JsonInputData data, FileObject file) throws Exception {
    throw new NotImplementedException();
  }
}
