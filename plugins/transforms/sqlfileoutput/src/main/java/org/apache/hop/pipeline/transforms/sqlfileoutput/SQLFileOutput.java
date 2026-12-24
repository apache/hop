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

package org.apache.hop.pipeline.transforms.sqlfileoutput;

import java.io.BufferedOutputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.io.CountingOutputStream;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageFileIoEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class SQLFileOutput extends BaseTransform<SQLFileOutputMeta, SQLFileOutputData> {
  private static final Class<?> PKG = SQLFileOutputMeta.class;

  /** Bytes collected before a write reaches the file: one statement is around 100-500. */
  private static final int OUTPUT_BUFFER_SIZE = 65_536;

  String schemaTable;
  String schemaName;
  String tableName;

  public SQLFileOutput(
      TransformMeta transformMeta,
      SQLFileOutputMeta meta,
      SQLFileOutputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // this also waits for a previous transform to be finished.
    if (r == null) { // no more input to be expected...
      closeFile();
      setOutputDone();
      return false;
    }
    if (first) {
      first = false;
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
      // Columns written in the CREATE TABLE and INSERT statements. This fails with a clear
      // error if "Specify table fields" is enabled with an empty grid or an unknown field.
      data.insertRowMeta = meta.getSqlRowMeta(getInputRowMeta());
      if (meta.isSpecifyFields()) {
        // positions of the selected fields in the incoming row (validated just above)
        data.fieldIndexes = new int[meta.getSqlFileOutputFields().size()];
        for (int i = 0; i < data.fieldIndexes.length; i++) {
          data.fieldIndexes[i] =
              getInputRowMeta().indexOfValue(meta.getSqlFileOutputFields().get(i).getName());
        }
      } else {
        data.fieldIndexes = null;
      }
      if (meta.getFile().isDoNotOpenNewFileInit() && !isInEngineBundle() && !openNewFile()) {
        logError("Couldn't open file [" + buildFilename() + "]");
        setErrors(1);
        return false;
      }
    }

    boolean sendToErrorRow = false;
    String errorMessage = null;

    if (r != null
        && getLinesOutput() > 0
        && meta.getFile().getSplitEvery() > 0
        && ((getLinesOutput() + 1) % meta.getFile().getSplitEvery()) == 0) {

      // Done with this part or with everything.
      closeFile();

      // Not finished: open another file...
      if (r != null && !openNewFile()) {
        logError("Unable to open new file (split #" + data.splitnr + "...");
        setErrors(1);
        setOutputDone();
        return false;
      }
    }

    // In a Beam context every bundle writes a file of its own, opened with its first row
    if (isInEngineBundle() && data.writer == null && !openNewFile()) {
      logError("Couldn't open file [" + buildFilename() + "]");
      setErrors(1);
      return false;
    }

    try {
      if (getLinesOutput() == 0) {
        // Add creation table once to the top
        if (meta.isCreateTable()) {
          String crTable = data.db.getDDLCreationTable(schemaTable, data.insertRowMeta);

          if (isRowLevel()) {
            logRowlevel(BaseMessages.getString(PKG, "SQLFileOutputLog.OutputSQL", crTable));
          }
          // Write to file
          data.writer.write(crTable + Const.CR + Const.CR);
        }

        // Truncate table
        if (meta.isTruncateTable()) {
          // Write to file
          String truncatetable =
              data.db.getDDLTruncateTable(schemaName, tableName + ";" + Const.CR + Const.CR);
          data.writer.write(truncatetable);
        }
      }

    } catch (Exception e) {
      throw new HopTransformException(e.getMessage());
    }

    try {
      String sql = "";
      // Inserts are only skipped together with "Add create table statement", as in the dialog.
      boolean skipInserts = meta.isDoNotAddInsertStatements() && meta.isCreateTable();
      if (!skipInserts) {
        // Build the reduced data row matching data.insertRowMeta
        Object[] insertRowData = r;
        if (data.fieldIndexes != null) {
          insertRowData = new Object[data.fieldIndexes.length];
          for (int i = 0; i < data.fieldIndexes.length; i++) {
            insertRowData[i] = r[data.fieldIndexes[i]];
          }
        }

        // The quoted table and column names and the date formatters are worked out once.
        if (data.insertTemplate == null) {
          data.insertTemplate =
              data.db.getSqlOutputTemplate(
                  schemaName, tableName, data.insertRowMeta, meta.getDateFormat());
        }
        StringBuilder statement = data.statementBuffer;
        statement.setLength(0);
        data.insertTemplate.appendSql(statement, insertRowData);
        statement.append(';');

        // Do we start a new line for this statement ?
        if (meta.isStartNewLine()) {
          statement.append(Const.CR);
        }
        sql = statement.toString();
      }
      if (isRowLevel()) {
        logRowlevel(BaseMessages.getString(PKG, "SQLFileOutputLog.OutputSQL", sql));
      }

      try {
        // Write to file
        data.writer.write(sql);
      } catch (Exception e) {
        throw new HopTransformException(e.getMessage());
      }

      putRow(data.outputRowMeta, r); // in case we want it go further...
      incrementLinesOutput();

      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic("linenr " + getLinesRead());
      }
    } catch (HopException e) {

      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {

        logError(
            BaseMessages.getString(PKG, "SQLFileOutputMeta.Log.ErrorInTransform") + e.getMessage());
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(data.outputRowMeta, r, 1, errorMessage, null, "SFO001");
        r = null;
      }
    }

    return true;
  }

  public String buildFilename() {
    return meta.buildFilename(
        this, resolve(meta.getFile().getFileName()), getCopy(), data.splitnr, beamSuffix());
  }

  /**
   * In a Beam context the log channel id and the bundle number: every instance and every bundle
   * writes a file of its own. Null on other engines.
   */
  private String beamSuffix() {
    return isInEngineBundle() ? "_" + getLogChannelId() + "_" + data.getBeamBundleNr() : null;
  }

  /** In a Beam context the file of the bundle is closed, so the next bundle writes a new one. */
  @Override
  public void finishBundle() throws HopException {
    if (isInEngineBundle() && !closeFile()) {
      throw new HopException("Unable to close file of transform '" + getTransformName() + "'");
    }
  }

  public boolean openNewFile() {
    boolean retval = false;
    data.writer = null;

    try {

      String filename = buildFilename();
      if (meta.isAddToResult()) {
        // Add this to the result file names...
        ResultFile resultFile =
            new ResultFile(
                ResultFile.FILE_TYPE_GENERAL,
                HopVfs.getFileObject(filename, variables),
                getPipelineMeta().getName(),
                getTransformName());
        resultFile.setComment("This file was created with a text file output transform");
        addResultFile(resultFile);
      }
      OutputStream outputStream;

      if (isDetailed()) {
        logDetailed("Opening output stream in nocompress mode");
      }
      data.fos =
          new CountingOutputStream(
              HopVfs.getOutputStream(filename, meta.getFile().isFileAppended(), variables));
      outputStream = data.fos;

      if (!Utils.isEmpty(meta.getEncoding())) {
        if (isBasic()) {
          logDetailed("Opening output stream in encoding: " + meta.getEncoding());
        }
        data.writer =
            new OutputStreamWriter(
                new BufferedOutputStream(outputStream, OUTPUT_BUFFER_SIZE),
                resolve(meta.getEncoding()));
      } else {
        if (isBasic()) {
          logDetailed("Opening output stream in default encoding");
        }
        data.writer =
            new OutputStreamWriter(new BufferedOutputStream(outputStream, OUTPUT_BUFFER_SIZE));
      }

      if (isDetailed()) {
        logDetailed("Opened new file with name [" + filename + "]");
      }

      data.currentOutputFilename = filename;
      data.splitnr++;

      retval = true;

    } catch (Exception e) {
      logError("Error opening new file : " + e.toString());
    }

    return retval;
  }

  private boolean closeFile() {
    boolean retval = false;

    try {
      if (data.writer != null) {
        if (isDebug()) {
          logDebug("Closing output stream");
        }
        data.writer.close();
        if (isDebug()) {
          logDebug("Closed output stream");
        }
        data.writer = null;
      }

      if (data.fos != null) {
        if (isDebug()) {
          logDebug("Closing normal file ..");
        }
        if (data.fos instanceof CountingOutputStream cos) {
          long written = cos.getCount();
          addDataVolumeOut(written);
          if (!data.isBeamContext()
              && written > 0
              && data.currentOutputFilename != null
              && LineageSinkRoutes.isEnabled(this)) {
            try {
              FileObject outFile = HopVfs.getFileObject(data.currentOutputFilename, variables);
              LineageFileIoEmitter.emitTransformFileIo(
                  this, FileIoOperation.WRITE, null, outFile, written, true, null);
            } catch (Exception ignored) {
              // optional lineage
            }
          }
        }
        data.currentOutputFilename = null;
        data.fos.close();
        data.fos = null;
      }

      retval = true;
    } catch (Exception e) {
      logError("Exception trying to close file: " + e.toString());
      setErrors(1);
      retval = false;
    }

    return retval;
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.sql_file_output.create_table",
                meta.isCreateTable(),
                "hop.sql_file_output.truncate_table",
                meta.isTruncateTable(),
                "hop.sql_file_output.omit_inserts",
                meta.isDoNotAddInsertStatements(),
                "hop.sql_file_output.specify_fields",
                meta.isSpecifyFields()));

    if (super.init()) {
      try {
        DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
        if (databaseMeta == null) {
          throw new HopTransformException("The connection is not defined (empty)");
        }
        if (databaseMeta == null) {
          logError(
              BaseMessages.getString(
                  PKG, "SQLFileOutput.Init.ConnectionMissing", getTransformName()));
          return false;
        }
        data.db = new Database(this, this, databaseMeta);

        if (isBasic()) {
          logBasic("Connected to database [" + meta.getConnection() + "]");
        }

        if (meta.getFile().isCreateParentFolder()) {
          // Check for parent folder
          FileObject parentfolder = null;
          try {
            // Get parent folder
            String filename = resolve(meta.getFile().getFileName());
            parentfolder = HopVfs.getFileObject(filename, variables).getParent();
            if (!parentfolder.exists()) {
              if (isBasic()) {
                logBasic(
                    "Folder parent",
                    "Folder parent " + parentfolder.getName() + " does not exist !");
              }
              parentfolder.createFolder();
              if (isBasic()) {
                logBasic("Folder parent", "Folder parent was created.");
              }
            }
          } catch (Exception e) {
            logError("Couldn't created parent folder " + parentfolder.getName());
            setErrors(1L);
            stopAll();
          } finally {
            if (parentfolder != null) {
              try {
                parentfolder.close();
              } catch (Exception ex) {
                /* Ignore */
              }
            }
          }
        }

        // In a Beam context the file of a bundle opens with its first row
        if (!meta.getFile().isDoNotOpenNewFileInit() && !isInEngineBundle() && !openNewFile()) {
          logError("Couldn't open file [" + buildFilename() + "]");
          setErrors(1L);
          stopAll();
        }

        tableName = resolve(meta.getTableName());
        schemaName = resolve(meta.getSchemaName());

        if (Utils.isEmpty(tableName)) {
          throw new HopTransformException("The tablename is not defined (empty)");
        }

        schemaTable =
            data.db.getDatabaseMeta().getQuotedSchemaTableCombination(this, schemaName, tableName);

      } catch (Exception e) {
        logError("An error occurred intialising this transform: " + e.getMessage());
        stopAll();
        setErrors(1);
      }

      return true;
    }
    return false;
  }
}
