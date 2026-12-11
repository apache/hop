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

package org.apache.hop.pipeline.transforms.changefileencoding;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.Charset;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Change file encoding * */
public class ChangeFileEncoding
    extends BaseTransform<ChangeFileEncodingMeta, ChangeFileEncodingData> {

  private static final Class<?> PKG = ChangeFileEncoding.class;

  private static final String COULD_NOT_FIND_FIELD =
      "ChangeFileEncoding.Exception.CouldnotFindField";

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    final String sourceCharset = canonicalCharset(meta.getSourceEncoding());
    if (sourceCharset != null) {
      attributes.put("hop.transform.encoding.source", sourceCharset);
    }
    final String targetCharset = canonicalCharset(meta.getTargetEncoding());
    if (targetCharset != null) {
      attributes.put("hop.transform.encoding.target", targetCharset);
    }
    attributes.put("hop.transform.file.create_parent", meta.isCreateParentFolder());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    return super.init();
  }

  private static String canonicalCharset(String name) {
    if (Utils.isEmpty(name)) {
      return null;
    }
    try {
      return Charset.forName(name).name();
    } catch (Exception e) {
      return null;
    }
  }

  public ChangeFileEncoding(
      TransformMeta transformMeta,
      ChangeFileEncodingMeta meta,
      ChangeFileEncodingData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] outputRow = getRow(); // Get row from input rowset & set row busy!
    if (outputRow == null) {
      // no more input to be expected...
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      // get the RowMeta
      data.inputRowMeta = getInputRowMeta().clone();

      // Check is source filename field is provided
      if (Utils.isEmpty(meta.getFilenameField())) {
        logError(BaseMessages.getString(PKG, "ChangeFileEncoding.Error.FilenameFieldMissing"));
        throw new HopException(
            BaseMessages.getString(PKG, "ChangeFileEncoding.Error.FilenameFieldMissing"));
      }

      // Check is target filename field is provided
      if (Utils.isEmpty(meta.getTargetFilenameField())) {
        throw new HopException(
            BaseMessages.getString(PKG, "ChangeFileEncoding.Error.TargetFilenameFieldMissing"));
      }

      // cache the position of the field
      data.indexOfFileename = data.inputRowMeta.indexOfValue(meta.getFilenameField());
      if (data.indexOfFileename < 0) {
        // The field is unreachable !
        logError(
            BaseMessages.getString(PKG, COULD_NOT_FIND_FIELD)
                + "["
                + meta.getFilenameField()
                + "]");
        throw new HopException(
            BaseMessages.getString(PKG, COULD_NOT_FIND_FIELD, meta.getFilenameField()));
      }
      // cache the position of the field
      data.indexOfTargetFileename = data.inputRowMeta.indexOfValue(meta.getTargetFilenameField());
      if (data.indexOfTargetFileename < 0) {
        // The field is unreachable !
        logError(
            BaseMessages.getString(PKG, COULD_NOT_FIND_FIELD)
                + "["
                + meta.getTargetFilenameField()
                + "]");
        throw new HopException(
            BaseMessages.getString(PKG, COULD_NOT_FIND_FIELD, meta.getTargetFilenameField()));
      }

      // Check source encoding
      data.sourceEncoding = resolve(meta.getSourceEncoding());

      // Check target encoding
      data.targetEncoding = resolve(meta.getTargetEncoding());

      if (Utils.isEmpty(data.targetEncoding)) {
        throw new HopException(
            BaseMessages.getString(PKG, "ChangeFileEncoding.Exception.TargetEncodingEmpty"));
      }

      // End If first
    }

    try {
      // get source filename
      String sourceFilename = data.inputRowMeta.getString(outputRow, data.indexOfFileename);
      if (Utils.isEmpty(sourceFilename)) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "ChangeFileEncoding.Error.SourceFileIsEmpty", meta.getFilenameField()));
      }

      // get target filename
      String targetFilename = data.inputRowMeta.getString(outputRow, data.indexOfTargetFileename);
      if (Utils.isEmpty(targetFilename)) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "ChangeFileEncoding.Error.TargetFileIsEmpty", meta.getTargetFilenameField()));
      }

      data.sourceFile = HopVfs.getFileObject(sourceFilename, variables);

      // Check if source file exists
      if (!data.sourceFile.exists()) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "ChangeFileEncoding.Error.SourceFileNotExists", sourceFilename));
      }

      // Check if source file is a file
      if (data.sourceFile.getType() != FileType.FILE) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "ChangeFileEncoding.Error.SourceFileNotAFile", sourceFilename));
      }

      data.targetFile = HopVfs.getFileObject(targetFilename, variables);

      // create the folder of the target file only if it does not exist
      FileObject targetFolder = data.targetFile.getParent();
      if (!targetFolder.exists()) {
        if (meta.isCreateParentFolder()) {
          targetFolder.createFolder();
        } else {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "ChangeFileEncoding.Error.ParentFolderNotExist", targetFolder.toString()));
        }
      }

      // Change file encoding
      changeEncoding(targetFilename);

      putRow(data.inputRowMeta, outputRow); // copy row to output rowset(s)

      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG,
                "ChangeFileEncoding.LineNumber",
                getLinesRead() + " : " + getInputRowMeta().getString(outputRow)));
      }
    } catch (Exception e) {
      boolean sendToErrorRow = false;
      String errorMessage = null;

      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {
        logError(
            BaseMessages.getString(PKG, "ChangeFileEncoding.ErrorInTransformRunning")
                + e.getMessage());
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(
            getInputRowMeta(),
            outputRow,
            1,
            errorMessage,
            meta.getFilenameField(),
            "ChangeFileEncoding001");
      }
    }

    return true;
  }

  private void changeEncoding(String targetFilename) throws HopException {

    BufferedWriter buffWriter = null;
    BufferedReader buffReader = null;

    try {
      buffWriter =
          new BufferedWriter(
              new OutputStreamWriter(
                  HopVfs.getOutputStream(data.targetFile, false), data.targetEncoding));
      if (Utils.isEmpty(data.sourceEncoding)) {
        buffReader =
            new BufferedReader(new InputStreamReader(HopVfs.getInputStream(data.sourceFile)));
      } else {
        buffReader =
            new BufferedReader(
                new InputStreamReader(HopVfs.getInputStream(data.sourceFile), data.sourceEncoding));
      }

      char[] cBuf = new char[8192];
      int readSize = 0;
      while ((readSize = buffReader.read(cBuf)) != -1) {
        buffWriter.write(cBuf, 0, readSize);
      }

      // add filename to result filenames?
      if (meta.isAddSourceResultFilenames()) {
        // Add this to the result file names...
        ResultFile resultFile =
            new ResultFile(
                ResultFile.FILE_TYPE_GENERAL,
                data.sourceFile,
                getPipelineMeta().getName(),
                getTransformName());
        resultFile.setComment(
            BaseMessages.getString(PKG, "ChangeFileEncoding.Log.FileAddedResult"));
        addResultFile(resultFile);

        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "ChangeFileEncoding.Log.FilenameAddResult", data.sourceFile.toString()));
        }
      }
      // add filename to result filenames?
      if (meta.isAddTargetResultFilenames()) {
        // Add this to the result file names...
        ResultFile resultFile =
            new ResultFile(
                ResultFile.FILE_TYPE_GENERAL,
                data.targetFile,
                getPipelineMeta().getName(),
                getTransformName());
        resultFile.setComment(
            BaseMessages.getString(PKG, "ChangeFileEncoding.Log.FileAddedResult"));
        addResultFile(resultFile);

        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "ChangeFileEncoding.Log.FilenameAddResult", targetFilename));
        }
      }

    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "ChangeFileEncoding.Error.CreatingFile"), e);
    } finally {
      try {
        if (buffWriter != null) {
          buffWriter.flush();
          buffWriter.close();
        }
        if (buffReader != null) {
          buffReader.close();
        }
      } catch (Exception e) {
        // Ignore
      }
    }
  }

  @Override
  public void dispose() {

    if (data.sourceFile != null) {
      try {
        data.sourceFile.close();
      } catch (Exception e) {
        // ignore
      }
    }
    if (data.targetFile != null) {
      try {
        data.targetFile.close();
      } catch (Exception e) {
        // ignore
      }
    }
    super.dispose();
  }
}
