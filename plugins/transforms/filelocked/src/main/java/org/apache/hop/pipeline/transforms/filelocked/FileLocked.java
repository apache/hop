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

package org.apache.hop.pipeline.transforms.filelocked;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.actions.checkfilelocked.LockFile;

/** Check if a file is locked * */
public class FileLocked extends BaseTransform<FileLockedMeta, FileLockedData> {

  private static final Class<?> PKG = FileLockedMeta.class;

  public FileLocked(
      TransformMeta transformMeta,
      FileLockedMeta meta,
      FileLockedData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...

      setOutputDone();
      return false;
    }

    boolean fileLocked = false;

    if (first) {
      first = false;
      // get the RowMeta
      data.previousRowMeta = getInputRowMeta().clone();
      data.NrPrevFields = data.previousRowMeta.size();
      data.outputRowMeta = data.previousRowMeta;
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      // Check is filename field is provided
      if (Utils.isEmpty(meta.getFilenamefield())) {
        logError(BaseMessages.getString(PKG, "FileLocked.Error.FilenameFieldMissing"));
        throw new HopException(
            BaseMessages.getString(PKG, "FileLocked.Error.FilenameFieldMissing"));
      }

      // cache the position of the field
      if (data.indexOfFileename < 0) {
        data.indexOfFileename = data.previousRowMeta.indexOfValue(meta.getFilenamefield());
        if (data.indexOfFileename < 0) {
          // The field is unreachable !
          logError(
              BaseMessages.getString(PKG, "FileLocked.Exception.CouldnotFindField")
                  + "["
                  + meta.getFilenamefield()
                  + "]");
          throw new HopException(
              BaseMessages.getString(
                  PKG, "FileLocked.Exception.CouldnotFindField", meta.getFilenamefield()));
        }
      }
    } // End If first

    try {
      // get filename
      String filename = data.previousRowMeta.getString(r, data.indexOfFileename);
      if (!Utils.isEmpty(filename)) {
        // Check if file
        LockFile locked = new LockFile(filename, variables);
        fileLocked = locked.isLocked();

        // add filename to result filenames?
        if (meta.isAddresultfilenames()) {
          // Add this to the result file names...
          ResultFile resultFile =
              new ResultFile(
                  ResultFile.FILE_TYPE_GENERAL,
                  HopVfs.getFileObject(filename, variables),
                  getPipelineMeta().getName(),
                  getTransformName());
          resultFile.setComment(BaseMessages.getString(PKG, "FileLocked.Log.FileAddedResult"));
          addResultFile(resultFile);

          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "FileLocked.Log.FilenameAddResult", filename));
          }
        }
      }

      // add file locked
      Object[] outputRow = RowDataUtil.addValueData(r, data.NrPrevFields, fileLocked);
      putRow(data.outputRowMeta, outputRow); // copy row to output

      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(
                PKG,
                "FileLocked.LineNumber",
                getLinesRead() + " : " + data.outputRowMeta.getString(outputRow)));
      }
    } catch (Exception e) {
      boolean sendToErrorRow = false;
      String errorMessage = null;

      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {
        logError(
            BaseMessages.getString(PKG, "FileLocked.ErrorInTransformRunning") + e.getMessage());
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(getInputRowMeta(), r, 1, errorMessage, meta.getResultfieldname(), "FileLocked001");
      }
    }

    return true;
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.transform.file.add_result", meta.isAddresultfilenames());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (super.init()) {
      if (Utils.isEmpty(meta.getResultfieldname())) {
        logError(BaseMessages.getString(PKG, "FileLocked.Error.ResultFieldMissing"));
        return false;
      }
      return true;
    }
    return false;
  }
}
