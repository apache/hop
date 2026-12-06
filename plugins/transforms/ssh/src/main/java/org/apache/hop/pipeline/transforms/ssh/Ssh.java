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

package org.apache.hop.pipeline.transforms.ssh;

import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Write commands to SSH * */
public class Ssh extends BaseTransform<SshMeta, SshData> {
  private static final Class<?> PKG = SshMeta.class;

  public Ssh(
      TransformMeta transformMeta,
      SshMeta meta,
      SshData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row;
    if (meta.isDynamicCommandField()) {
      row = getRow();
      if (row == null) {
        setOutputDone();
        return false;
      }
      if (first) {
        first = false;
        data.outputRowMeta = getInputRowMeta().clone();
        data.nrInputFields = data.outputRowMeta.size();
        meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
        data.nrOutputFields = data.outputRowMeta.size();

        // Check if commands field is provided
        if (meta.isDynamicCommandField()) {
          if (Utils.isEmpty(meta.getCommandFieldName())) {
            throw new HopException(BaseMessages.getString(PKG, "SSH.Error.CommandFieldMissing"));
          }
          // cache the position of the source filename field
          data.indexOfCommand = data.outputRowMeta.indexOfValue(meta.getCommandFieldName());
          if (data.indexOfCommand < 0) {
            // The field is unreachable !
            throw new HopException(
                BaseMessages.getString(
                    PKG, "SSH.Exception.CouldNotFindField", meta.getCommandFieldName()));
          }
        }
      }
    } else {
      if (!data.wroteOneRow) {
        // empty row
        row = new Object[] {};
        incrementLinesRead();
        data.wroteOneRow = true;
        if (first) {
          first = false;
          data.outputRowMeta = new RowMeta();
          data.nrInputFields = 0;
          meta.getFields(
              data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
          data.nrOutputFields = data.outputRowMeta.size();
          data.commands = resolve(meta.getCommand());
        }
      } else {
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
    }

    IRowMeta imeta = getInputRowMeta();
    if (imeta == null) {
      imeta = new RowMeta();
      this.setInputRowMeta(imeta);
    }
    // Reserve room
    Object[] rowData = new Object[data.nrOutputFields];
    // no data is changed, clone is not needed here.
    if (data.nrInputFields >= 0) {
      System.arraycopy(row, 0, rowData, 0, data.nrInputFields);
    }
    int index = data.nrInputFields;

    try {
      if (meta.isDynamicCommandField()) {
        // get commands
        data.commands = data.outputRowMeta.getString(row, data.indexOfCommand);
        if (Utils.isEmpty(data.commands)) {
          throw new HopException(BaseMessages.getString(PKG, "SSH.Error.MessageEmpty"));
        }
      }

      if (isDebug()) {
        logDebug(BaseMessages.getString(PKG, "SSH.Log.SessionOpened"));
      }

      // execute commands
      if (isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "SSH.Log.RunningCommand", data.commands));
      }
      SessionResult sessionresult =
          SessionResult.executeCommand(
              data.session, data.commands, data.commandTimeOutMs, this::isStopped);
      if (isDebug()) {
        logDebug(
            BaseMessages.getString(
                PKG,
                "SSH.Log.ExecutedSshCommand",
                data.commands,
                sessionresult.getStdOut(),
                sessionresult.getStdErr()));
      }

      // Add stdout to output
      rowData[index++] = sessionresult.getStd();

      if (!Utils.isEmpty(data.stdTypeField)) {
        // Add stdtype to output
        rowData[index] = sessionresult.isStdErrorType();
      }

      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(
                PKG, "SSH.Log.OutputLine", data.outputRowMeta.getString(rowData)));
      }

      putRow(data.outputRowMeta, rowData);

      if (checkFeedback(getLinesRead()) && isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "SSH.LineNumber", "" + getLinesRead()));
      }
    } catch (Exception e) {
      if (isStopped()) {
        // The pipeline was stopped while the command was running
        setOutputDone();
        return false;
      }
      String errorMessage = null;

      if (getTransformMeta().isDoingErrorHandling()) {
        errorMessage = e.toString();
      } else {
        logError(BaseMessages.getString(PKG, "SSH.ErrorInTransformRunning") + e.getMessage());
        setErrors(1);
        stopAll();
        // signal end to receiver(s)
        setOutputDone();
        return false;
      }
      // Simply add this row to the error row
      putError(getInputRowMeta(), row, 1, errorMessage, null, "SSH001");
    } finally {
      if (isDebug()) {
        logDebug(BaseMessages.getString(PKG, "SSH.Log.SessionClosed"));
      }
    }

    return true;
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.ssh.dynamic_command",
                meta.isDynamicCommandField(),
                "hop.ssh.private_key_auth",
                meta.isUsePrivateKey()));

    if (super.init()) {

      // Check target server
      if (Utils.isEmpty(meta.getServerName())) {
        logError(BaseMessages.getString(PKG, "SSH.MissingServerName"));
      }

      // Check if username field is provided
      if (Utils.isEmpty(meta.getUserName())) {
        logError(BaseMessages.getString(PKG, "SSH.Error.UserNamedMissing"));
        return false;
      }

      // Get output fields
      data.stdOutField = resolve(meta.getStdOutFieldName());
      if (Utils.isEmpty(data.stdOutField)) {
        logError(BaseMessages.getString(PKG, "SSH.Error.StdOutFieldNameMissing"));
        return false;
      }
      data.stdTypeField = resolve(meta.getStdErrFieldName());
      data.commandTimeOutMs = Const.toLong(resolve(meta.getCommandTimeOut()), 0L) * 1000L;

      try {
        // Open connection
        data.session = SshData.openConnection(this, meta);

        if (isDebug()) {
          logDebug(BaseMessages.getString(PKG, "SSH.Log.ConnectionOpened"));
        }

      } catch (Exception e) {
        logError(BaseMessages.getString(PKG, "SSH.Error.OpeningConnection", e.getMessage()));
        return false;
      }

      return true;
    }
    return false;
  }

  @Override
  public void dispose() {
    if (data.session != null && data.session.isConnected()) {
      data.session.disconnect();
      data.session = null;
    }
    super.dispose();
  }
}
