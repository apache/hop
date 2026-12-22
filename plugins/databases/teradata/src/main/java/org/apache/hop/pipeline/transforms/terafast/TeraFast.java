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

package org.apache.hop.pipeline.transforms.terafast;

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Assert;
import org.apache.hop.core.util.ConfigurableStreamLogger;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class TeraFast extends BaseTransform<TeraFastMeta, TeraFastData> {

  private static final Class<?> PKG = TeraFastMeta.class;

  private Process process;

  private OutputStream fastload;

  private OutputStream dataFile;

  private PrintStream dataFilePrintStream;

  private SimpleDateFormat simpleDateFormat;

  public TeraFast(
      final TransformMeta transformMeta,
      final TeraFastMeta meta,
      final TeraFastData data,
      final int copyNr,
      final PipelineMeta pipelineMeta,
      final Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * Create the command line for a fastload process depending on the meta information supplied.
   *
   * @return The string to execute.
   * @throws HopException Upon any exception
   */
  public String createCommandLine() throws HopException {
    if (StringUtils.isBlank(this.meta.getFastloadPath())) {
      throw new HopException("Fastload path not set");
    }
    final StringBuilder builder = new StringBuilder();
    try {
      final FileObject fileObject =
          HopVfs.getFileObject(resolve(this.meta.getFastloadPath()), variables);
      final String fastloadExec = HopVfs.getFilename(fileObject);
      builder.append(fastloadExec);
    } catch (Exception e) {
      throw new HopException("Error retrieving fastload application string", e);
    }
    // Add log error log, if set.
    if (StringUtils.isNotBlank(this.meta.getLogFile())) {
      try {
        FileObject fileObject = HopVfs.getFileObject(resolve(this.meta.getLogFile()), variables);
        builder.append(" -e ");
        builder.append("\"" + HopVfs.getFilename(fileObject) + "\"");
      } catch (Exception e) {
        throw new HopException("Error retrieving logfile string", e);
      }
    }
    return builder.toString();
  }

  protected void verifyDatabaseConnection() throws HopException {
    // Confirming Database Connection is defined.
    DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnectionName(), variables);
    if (databaseMeta == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "TeraFastDialog.GetSQL.NoConnectionDefined"));
    }
  }

  @Override
  public boolean init() {
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.database_component.truncate_table", meta.isTruncateTable(),
            "hop.database_component.use_control_file", meta.isUseControlFile()));
    simpleDateFormat = new SimpleDateFormat(FastloadControlBuilder.DEFAULT_DATE_FORMAT);
    if (super.init()) {
      try {
        verifyDatabaseConnection();
      } catch (HopException ex) {
        logError(ex.getMessage());
        return false;
      }
      return true;
    }
    return false;
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] row = getRow();
    if (row == null) {

      /* In case we have no data, we need to ensure that the printstream was ever initialized. It will if there is
       *  data. So we check for a null printstream, then we close the dataFile and execute only if it existed.
       */
      if (this.dataFilePrintStream != null) {
        this.dataFilePrintStream.close();
        IOUtils.closeQuietly(this.dataFile);
        this.execute();
      }

      setOutputDone();

      try {
        logBasic(BaseMessages.getString(PKG, "TeraFast.Log.WatingForFastload"));
        if (this.process != null) {
          final int exitVal = this.process.waitFor();
          if (exitVal != 0) {
            setErrors(1);
          }
          logBasic(BaseMessages.getString(PKG, "TeraFast.Log.ExitValueFastloadPath", "" + exitVal));
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        logError(BaseMessages.getString(PKG, "TeraFast.Log.ErrorInTransform"), e);
        this.setErrors(1);
        stopAll();
      } catch (Exception e) {
        logError(BaseMessages.getString(PKG, "TeraFast.Log.ErrorInTransform"), e);
        this.setErrors(1);
        stopAll();
      }

      return false;
    }

    if (this.first) {
      this.first = false;
      try {
        final File tempDataFile = new File(resolveFileName(this.meta.getDataFile()));
        this.dataFile = FileUtils.openOutputStream(tempDataFile);
        this.dataFilePrintStream = new PrintStream(dataFile);
      } catch (IOException e) {
        throw new HopException("Cannot open data file [path=" + this.dataFile + "]", e);
      }

      // determine column sort order according to field mapping
      // thus the columns in the generated datafile are always in the same order and have the same
      // size as in the
      // targetTable
      IRowMeta tableRowMeta = this.meta.getRequiredFields(this);
      IRowMeta streamRowMeta =
          this.getPipelineMeta().getPrevTransformFields(this, this.getTransformMeta());
      List<Integer> columnSortOrder = new ArrayList<>(tableRowMeta.size());
      for (int i = 0; i < tableRowMeta.size(); i++) {
        IValueMeta column = tableRowMeta.getValueMeta(i);
        int tableIndex = this.meta.getTableFieldList().indexOf(column.getName());
        if (tableIndex >= 0) {
          String streamField = this.meta.getStreamFieldList().get(tableIndex);
          columnSortOrder.add(streamRowMeta.indexOfValue(streamField));
        }
      }
    }

    writeToDataFile(getInputRowMeta(), row);
    return true;
  }

  /**
   * Write a single row to the temporary data file.
   *
   * @param iRowMeta describe the row of data
   * @param row row entries
   * @throws HopException ...
   */
  public void writeToDataFile(IRowMeta iRowMeta, Object[] row) throws HopException {
    // Write the data to the output
    IValueMeta valueMeta = null;

    for (int i = 0; i < row.length; i++) {
      if (row[i] == null) {
        break; // no more rows
      }
      valueMeta = iRowMeta.getValueMeta(i);
      if (row[i] != null) {
        switch (valueMeta.getType()) {
          case IValueMeta.TYPE_STRING:
            String s = iRowMeta.getString(row, i);
            dataFilePrintStream.print(pad(valueMeta, s));
            break;
          case IValueMeta.TYPE_INTEGER:
            Long l = iRowMeta.getInteger(row, i);
            dataFilePrintStream.print(pad(valueMeta, l.toString()));
            break;
          case IValueMeta.TYPE_NUMBER:
            Double d = iRowMeta.getNumber(row, i);
            dataFilePrintStream.print(pad(valueMeta, d.toString()));
            break;
          case IValueMeta.TYPE_BIGNUMBER:
            BigDecimal bd = iRowMeta.getBigNumber(row, i);
            dataFilePrintStream.print(pad(valueMeta, bd.toString()));
            break;
          case IValueMeta.TYPE_DATE:
            Date dt = iRowMeta.getDate(row, i);
            dataFilePrintStream.print(simpleDateFormat.format(dt));
            break;
          case IValueMeta.TYPE_BOOLEAN:
            Boolean b = iRowMeta.getBoolean(row, i);
            if (b) {
              dataFilePrintStream.print("Y");
            } else {
              dataFilePrintStream.print("N");
            }
            break;
          case IValueMeta.TYPE_BINARY:
            byte[] byt = iRowMeta.getBinary(row, i);
            if (byt != null) {
              dataFilePrintStream.print(hexFieldForFastLoad(byt));
            }
            break;
          default:
            throw new HopException(
                BaseMessages.getString(
                    PKG, "TeraFast.Exception.TypeNotSupported", valueMeta.getType()));
        }
      }
      dataFilePrintStream.print(FastloadControlBuilder.DATAFILE_COLUMN_SEPERATOR);
    }
    dataFilePrintStream.print(Const.CR);
  }

  /** FastLoad VARTEXT reads BYTE/VARBYTE values as hexadecimal strings with no prefix. */
  @VisibleForTesting
  static String hexFieldForFastLoad(byte[] bytes) {
    return bytes == null ? null : Hex.encodeHexString(bytes);
  }

  @VisibleForTesting
  void setDataFilePrintStream(PrintStream printStream) {
    this.dataFilePrintStream = printStream;
  }

  private String pad(IValueMeta iValueMeta, String data) {
    StringBuilder padding = new StringBuilder(data);
    int padLength = iValueMeta.getLength() - data.length();
    int currentPadLength = 0;
    while (currentPadLength < padLength) {
      padding.append(" ");
      currentPadLength++;
    }
    return padding.toString();
  }

  /**
   * Execute fastload.
   *
   * @throws HopException ...
   */
  public void execute() throws HopException {
    if (this.meta.isTruncateTable()) {
      DatabaseMeta databaseMeta =
          getPipelineMeta().findDatabase(meta.getConnectionName(), variables);
      Database db = new Database(this, this, databaseMeta);
      db.connect();
      db.truncateTable(this.meta.getTargetTable());
      db.commit();
      db.disconnect();
    }
    startFastLoad();

    if (this.meta.isUseControlFile()) {
      this.invokeLoadingControlFile();
    } else {
      this.invokeLoadingCommand();
    }
  }

  /**
   * Start fastload command line tool and initialize streams.
   *
   * @throws HopException ...
   */
  private void startFastLoad() throws HopException {
    final String command = this.createCommandLine();
    this.logBasic("About to execute: " + command);
    try {
      this.process = Runtime.getRuntime().exec(command);
      new Thread(
              new ConfigurableStreamLogger(
                  getLogChannel(), this.process.getErrorStream(), LogLevel.ERROR, "ERROR"))
          .start();
      new Thread(
              new ConfigurableStreamLogger(
                  getLogChannel(), this.process.getInputStream(), LogLevel.DETAILED, "OUTPUT"))
          .start();
      this.fastload = this.process.getOutputStream();
    } catch (Exception e) {
      throw new HopException("Error while setup: " + command, e);
    }
  }

  /**
   * Invoke loading with control file.
   *
   * @throws HopException ...
   */
  private void invokeLoadingControlFile() throws HopException {
    File controlFile = null;
    final InputStream control;
    final String controlContent;
    try {
      controlFile = new File(resolveFileName(this.meta.getControlFile()));
      control = FileUtils.openInputStream(controlFile);
      controlContent = resolve(FileUtils.readFileToString(controlFile));
    } catch (IOException e) {
      throw new HopException("Cannot open control file [path=" + controlFile + "]", e);
    }
    try {
      IOUtils.write(controlContent, this.fastload);
      this.fastload.flush();
    } catch (IOException e) {
      throw new HopException(
          "Cannot pipe content of control file to fastload [path=" + controlFile + "]", e);
    } finally {
      IOUtils.closeQuietly(control);
      IOUtils.closeQuietly(this.fastload);
    }
  }

  /**
   * Invoke loading with loading commands.
   *
   * @throws HopException ...
   */
  private void invokeLoadingCommand() throws HopException {
    final FastloadControlBuilder builder = new FastloadControlBuilder();
    DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnectionName(), variables);
    builder.setSessions(this.meta.getSessions());
    builder.setErrorLimit(this.meta.getErrorLimit());

    java.util.Map<String, Object> teraFastAttributes = new java.util.LinkedHashMap<>();
    if (this.meta.getSessions() != null) {
      teraFastAttributes.put(
          "hop.database_component.sessions", this.meta.getSessions().longValue());
    }
    if (this.meta.getErrorLimit() != null) {
      teraFastAttributes.put(
          "hop.database_component.error_limit", this.meta.getErrorLimit().longValue());
    }
    ExecutionAttributes.merge(this, teraFastAttributes);
    final String logon = logonCommand(databaseMeta, this, false);
    builder.logon(logon);
    builder.setRecordFormat(FastloadControlBuilder.RECORD_VARTEXT);
    try {
      builder.define(
          this.meta.getRequiredFields(this),
          meta.getTableFieldList(),
          resolveFileName(this.meta.getDataFile()));
    } catch (Exception ex) {
      throw new HopException("Error defining data file!", ex);
    }
    builder.show();
    builder.beginLoading(databaseMeta.getPreferredSchemaName(), this.meta.getTargetTable());

    builder.insert(
        this.meta.getRequiredFields(this), meta.getTableFieldList(), this.meta.getTargetTable());
    builder.endLoading();
    builder.logoff();
    final String control = builder.toString();
    final String loggableControl = control.replace(logon, logonCommand(databaseMeta, this, true));
    try {
      logDetailed("Control file: " + loggableControl);
      IOUtils.write(control, this.fastload);
    } catch (IOException e) {
      throw new HopException(
          "Error while execution control command [controlCommand=" + loggableControl + "]", e);
    } finally {
      IOUtils.closeQuietly(this.fastload);
    }
  }

  /**
   * Build the logon string for the FastLoad LOGON command: [DBHOST]/[USER],[PASSWORD]. Variables in
   * the host, user name and password are resolved and an encrypted password is decrypted.
   *
   * @param databaseMeta the connection.
   * @param variables the variables to resolve against.
   * @param maskPassword true to replace the password with asterisks, for logging.
   * @return the logon string.
   */
  @VisibleForTesting
  static String logonCommand(
      final DatabaseMeta databaseMeta, final IVariables variables, final boolean maskPassword) {
    final String password =
        maskPassword
            ? "********"
            : Encr.decryptPasswordOptionallyEncrypted(
                variables.resolve(databaseMeta.getPassword()));
    final String hostname = variables.resolve(databaseMeta.getHostname());
    final String username = variables.resolve(databaseMeta.getUsername());
    Assert.assertNotBlank(hostname, "DB host must not be blank");
    Assert.assertNotBlank(username, "User must not be blank");
    return hostname + "/" + username + "," + Const.NVL(password, "");
  }

  @Override
  public void dispose() {

    try {
      if (this.fastload != null) {
        IOUtils.write(new FastloadControlBuilder().endLoading().toString(), this.fastload);
      }
    } catch (IOException e) {
      logError("Unexpected error encountered while issuing END LOADING", e);
    }
    IOUtils.closeQuietly(this.dataFile);
    IOUtils.closeQuietly(this.fastload);
    try {
      if (this.process != null) {
        int exitValue = this.process.waitFor();
        logDetailed("Exit value for the fastload process was : " + exitValue);
        if (exitValue != 0) {
          logError("Exit value for the fastload process was : " + exitValue);
          setErrors(1);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      setErrors(1);
      logError("Unexpected error encountered while finishing the fastload process", e);
    }

    super.dispose();
  }

  /**
   * @param fileName the filename to resolve. may contain Hop Environment variables.
   * @return the data file name.
   * @throws IOException ...
   */
  private String resolveFileName(final String fileName) throws HopException {
    final FileObject fileObject = HopVfs.getFileObject(resolve(fileName), variables);
    return HopVfs.getFilename(fileObject);
  }
}
