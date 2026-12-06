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
package org.apache.hop.pipeline.transforms.monetdbbulkloader;

import com.google.common.annotations.VisibleForTesting;
import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import org.apache.commons.codec.binary.Hex;
import org.apache.hop.core.Const;
import org.apache.hop.core.SqlStatement;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.util.StreamLogger;
import org.apache.hop.core.util.Utils;
import org.apache.hop.databases.monetdb.MonetDBDatabaseMeta;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.monetdb.mcl.io.BufferedMCLReader;
import org.monetdb.mcl.io.BufferedMCLWriter;
import org.monetdb.mcl.io.LineType;
import org.monetdb.mcl.net.MapiSocket;

public class MonetDbBulkLoader extends BaseTransform<MonetDbBulkLoaderMeta, MonetDbBulkLoaderData> {
  private static final Class<?> PKG =
      MonetDbBulkLoaderMeta.class; // for i18n purposes, needed by Translator2!!

  private IRowMeta physicalTableRowMeta;
  private static final String ERROR_LOADING_DATA = "Error loading data: ";
  DatabaseMeta databaseMeta;

  public MonetDbBulkLoader(
      TransformMeta transformMeta,
      MonetDbBulkLoaderMeta meta,
      MonetDbBulkLoaderData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  protected String escapeOsPath(String path, boolean isWindows) {

    StringBuilder sb = new StringBuilder();

    // should be done with a regex
    for (int i = 0; i < path.length(); i++) {
      char c = path.charAt(i);
      if (c == ' ') {
        sb.append(isWindows ? "^ " : "\\ ");
      } else {
        sb.append(c);
      }
    }
    return sb.toString();
  }

  public boolean execute(MonetDbBulkLoaderMeta meta) throws HopException {
    if (isDetailed()) {
      logDetailed("Started execute");
    }

    try {

      if (isDetailed()) {
        logDetailed("Auto String Length flag: " + meta.isAutoStringWidths());
      }

      String user = resolve(Const.NVL(databaseMeta.getUsername(), ""));
      String password = Utils.resolvePassword(variables, Const.NVL(databaseMeta.getPassword(), ""));

      MapiSocket mserver = getMonetDBConnection();
      data.mserver = mserver;

      data.in = mserver.getReader();
      data.out = mserver.getWriter();

      String error = data.in.discardRemainder();
      if (error != null) {
        throw new HopException("Error while connecting to MonetDB for bulk loading : " + error);
      }

      data.outputLogger = new StreamLogger(getLogChannel(), mserver.getInputStream(), "OUTPUT");

      // If the truncate table checkbox is checked, we can do the truncate here.
      if (meta.isTruncate()) {
        truncate();
      }

      Database db = null;
      // get table metadata, will be used later for date type identification (DATE, TIMESTAMP, ...)
      try {

        db = new Database(meta.getParent(), variables, databaseMeta);
        db.connect();
        physicalTableRowMeta = db.getTableFields(data.schemaTable);
      } catch (Exception e) {
        // try again, with the unquoted table...
        try {
          if (db != null) {
            physicalTableRowMeta = db.getTableFields(meta.getTableName());
          }
        } catch (Exception e1) {
          logBasic("Could not get metadata for the physical table " + data.schemaTable + ".");
        }
      } finally {
        if (db != null) {
          db.disconnect();
        }
      }
      meta.setCompatibilityDbVersionMode(variables);
    } catch (Exception ex) {
      throw new HopException(ex);
    }

    return true;
  }

  /**
   * The end-of-input branch of {@link #processRow()} flushes the buffer and closes the MonetDB
   * socket, but an error in the middle of the stream (the catch below) and a stop that breaks the
   * run loop mid-row never reach it - the socket, and the server-side load session it holds, then
   * stay open. Close it here as a backstop; {@link MapiSocket#close()} is null-guarded and
   * idempotent, so a normal, already-closed load is left untouched. See <a
   * href="https://github.com/apache/hop/issues/8288">issue 8288</a>.
   */
  @Override
  public void dispose() {
    if (data.mserver != null) {
      data.mserver.close();
      data.mserver = null;
    }
    super.dispose();
  }

  @Override
  public boolean processRow() throws HopException {
    try {
      Object[] r = getRow(); // Get row from input rowset & set row busy!
      if (r == null) { // no more input to be expected...

        setOutputDone();
        if (!first) {
          try {
            writeBufferToMonetDB(databaseMeta);
            data.out.flush();
          } finally {
            data.mserver.close();
          }
        }
        return false;
      }

      if (first) {
        first = false;

        // Cache field indexes.
        //
        data.keynrs = new int[meta.getFields().size()];
        for (int i = 0; i < data.keynrs.length; i++) {
          data.keynrs[i] = getInputRowMeta().indexOfValue(meta.getFields().get(i).getFieldStream());
        }

        // execute the psql statement...
        //
        execute(meta);
      }

      writeRowToMonetDB(getInputRowMeta(), r, databaseMeta);
      putRow(getInputRowMeta(), r);
      incrementLinesOutput();

      return true;
    } catch (Exception e) {
      logError(BaseMessages.getString(PKG, "MonetDBBulkLoader.Log.ErrorInTransform"), e);
      setErrors(1);
      stopAll();
      setOutputDone(); // signal end to receiver(s)
      return false;
    }
  }

  protected void writeRowToMonetDB(IRowMeta rowMeta, Object[] r, DatabaseMeta dm)
      throws HopException {
    if (data.bufferIndex == data.bufferSize || isDebug()) {
      writeBufferToMonetDB(dm);
    }
    addRowToBuffer(rowMeta, r);
  }

  /** MonetDB COPY INTO reads BLOB values as hexadecimal strings with no prefix. */
  @VisibleForTesting
  static String hexFieldForMonetDbCopy(IValueMeta valueMeta, Object valueData) throws HopException {
    byte[] bytes = valueMeta.getBinary(valueData);
    if (bytes == null) {
      return null;
    }
    return Hex.encodeHexString(bytes);
  }

  protected void addRowToBuffer(IRowMeta rowMeta, Object[] r) throws HopException {

    StringBuilder line = new StringBuilder();

    try {
      for (int i = 0; i < data.keynrs.length; i++) {
        if (i > 0) {
          line.append(data.separator);
        }

        int index = data.keynrs[i];
        IValueMeta valueMeta = rowMeta.getValueMeta(index);
        Object valueData = r[index];
        String nullRep = data.nullrepresentation;
        if (valueData != null) {
          switch (valueMeta.getType()) {
            case IValueMeta.TYPE_STRING:
              String str = valueMeta.getString(valueData);
              if (str == null || str.equals(nullRep)) {
                // don't quote our null representation
                line.append(str);
                break;
              }
              line.append(data.quote);

              // escape any backslashes
              //
              str = str.replace("\\", "\\\\");
              str = str.replace("\"", "\\\"");
              if (meta.isAutoStringWidths()) {
                int len = valueMeta.getLength();
                if (len < 1) {
                  len = MonetDBDatabaseMeta.DEFAULT_VARCHAR_LENGTH;
                }
                if (str.length() > len) {
                  str = str.substring(0, len);
                }
                line.append(str);
              } else {
                line.append(str);
              }

              line.append(data.quote);
              break;
            case IValueMeta.TYPE_INTEGER:
              if (valueMeta.isStorageBinaryString() && meta.getFields().get(i).isFieldFormatOk()) {
                line.append(valueMeta.getString(valueData));
              } else {
                Long value = valueMeta.getInteger(valueData);
                if (value == null) {
                  line.append(data.nullrepresentation);
                } else {
                  line.append(value);
                }
              }
              break;
            //
            // formatter pattern to
            // the user.
            //
            case IValueMeta.TYPE_TIMESTAMP, IValueMeta.TYPE_DATE:
              // Keep the data format as indicated.
              if (valueMeta.isStorageBinaryString() && meta.getFields().get(i).isFieldFormatOk()) {
                line.append(valueMeta.getString(valueData));
              } else {

                IValueMeta colMeta = null;
                if (physicalTableRowMeta != null) {
                  colMeta = physicalTableRowMeta.getValueMeta(index);
                }

                Date value = valueMeta.getDate(valueData);
                if (value == null) {
                  line.append(data.nullrepresentation);
                } else {

                  // MonetDB makes a distinction between the acceptable incoming string formats for
                  // the type DATE and TIMESTAMP.
                  //
                  // DATE - for date values (e.g., 2012-12-21)
                  // TIME - for time values (e.g., 15:51:36)
                  // TIMESTAMP - DATE and TIME put together (e.g., 2012-12-21 15:51:36)

                  if (colMeta != null
                      && colMeta.getOriginalColumnTypeName().equalsIgnoreCase("date")) {
                    line.append(data.monetDateMeta.getString(value));
                  } else if (colMeta != null
                      && colMeta.getOriginalColumnTypeName().equalsIgnoreCase("time")) {
                    line.append(data.monetTimeMeta.getString(value));
                  } else {
                    // colMeta.getOriginalColumnTypeName().equalsIgnoreCase("timestamp")
                    line.append(data.monetTimestampMeta.getString(value));
                  }
                }
              }
              break;
            case IValueMeta.TYPE_BOOLEAN:
              Boolean value = valueMeta.getBoolean(valueData);
              if (value == null) {
                line.append(data.nullrepresentation);
              } else {
                line.append(value.booleanValue());
              }
              break;

            case IValueMeta.TYPE_NUMBER:
              if (valueMeta.isStorageBinaryString() && meta.getFields().get(i).isFieldFormatOk()) {
                line.append(valueMeta.getString(valueData));
              } else {
                Double dbl = valueMeta.getNumber(valueData);
                if (dbl == null) {
                  line.append(data.nullrepresentation);
                } else {
                  IValueMeta colMeta = null;
                  if (physicalTableRowMeta != null) {
                    colMeta = physicalTableRowMeta.getValueMeta(index);
                  }
                  IValueMeta valueMetaInt = new ValueMetaInteger(valueMeta.getName());
                  Long precision = (long) colMeta.getPrecision();
                  line.append(
                      ValueDataUtil.round(
                          valueMeta,
                          dbl,
                          valueMetaInt,
                          precision,
                          java.math.BigDecimal.ROUND_HALF_UP));
                }
              }
              break;

            case IValueMeta.TYPE_BIGNUMBER:
              if (valueMeta.isStorageBinaryString() && meta.getFields().get(i).isFieldFormatOk()) {
                line.append(valueMeta.getString(valueData));
              } else {
                BigDecimal bd = valueMeta.getBigNumber(valueData);
                if (bd == null) {
                  line.append(data.nullrepresentation);
                } else {
                  IValueMeta colMeta = null;
                  if (physicalTableRowMeta != null) {
                    colMeta = physicalTableRowMeta.getValueMeta(index);
                  }
                  IValueMeta valueMetaInt = new ValueMetaInteger(valueMeta.getName());
                  Long precision = (long) colMeta.getPrecision();
                  line.append(
                      ValueDataUtil.round(
                          valueMeta,
                          bd,
                          valueMetaInt,
                          precision,
                          java.math.BigDecimal.ROUND_HALF_UP));
                }
              }
              break;
            case IValueMeta.TYPE_BINARY:
              String hex = hexFieldForMonetDbCopy(valueMeta, valueData);
              if (hex == null) {
                line.append(data.nullrepresentation);
              } else {
                line.append(hex);
              }
              break;
            default:
              break;
          }
        } else {
          line.append(data.nullrepresentation);
        }
      }

      // finally write a newline
      //
      line.append(data.newline);

      // Now that we have the line, grab the content and store it in the buffer...
      //
      data.rowBuffer[data.bufferIndex] = line.toString();
      data.bufferIndex++;
    } catch (Exception e) {
      throw new HopException("Error serializing rows of data to the MonetDB API (MAPI).", e);
    }
  }

  public void truncate() throws HopException {
    String cmd;
    String table = data.schemaTable;
    String truncateStatement =
        databaseMeta.getTruncateTableStatement(
            variables, meta.getSchemaName(), meta.getTableName());
    if (truncateStatement == null) {
      throw new HopException("Truncate table is not supported!");
    }
    cmd = truncateStatement + ";";

    try {
      executeSql(cmd);
    } catch (Exception e) {
      throw new HopException("Error while truncating table " + table, e);
    }
  }

  public void drop() throws HopException {
    try {
      executeSql("drop table " + data.schemaTable);
    } catch (Exception e) {
      throw new HopException("Error while dropping table " + data.schemaTable, e);
    }
  }

  public void autoAdjustSchema(MonetDbBulkLoaderMeta meta) throws HopException {

    if (isDetailed()) {
      logDetailed("Attempting to auto adjust table structure");
    }

    drop();

    if (isDetailed()) {
      logDetailed("getTransMeta: " + getTransformMeta());
    }
    if (isDetailed()) {
      logDetailed("getTransformname: " + getTransformName());
    }
    SqlStatement statement =
        meta.getTableDdl(variables, getPipelineMeta(), getTransformName(), true, data, true);
    if (isDetailed()) {
      logDetailed("Statement: " + statement);
    }
    if (isDetailed() && statement != null) {
      logDetailed("Statement has SQL: " + statement.hasSql());
    }

    if (statement != null && statement.hasSql()) {
      String cmd = statement.getSql();
      try {
        executeSql(cmd);
      } catch (Exception e) {
        throw new HopException("Error while creating table " + data.schemaTable, e);
      }
    }

    if (isDetailed()) {
      logDetailed("Successfull");
    }
  }

  protected void writeBufferToMonetDB(DatabaseMeta dm) throws HopException {
    if (data.bufferIndex == 0) {
      return;
    }

    try {
      StringBuilder cmdBuff = new StringBuilder();

      // first write the COPY INTO command...
      //

      String nullRep = resolve(meta.getNullRepresentation());
      if (nullRep == null) {
        nullRep = data.nullrepresentation;
      }

      cmdBuff
          .append("COPY ")
          .append(data.bufferIndex)
          .append(" RECORDS INTO ")
          .append(data.schemaTable)
          .append(" FROM STDIN USING DELIMITERS '")
          .append(data.separator)
          .append("','" + Const.CR + "','")
          .append(data.quote)
          .append("' NULL AS '" + nullRep + "';");
      String cmd = cmdBuff.toString();

      // See if we need to execute extra SQL statements...

      String sql = dm.getConnectSql();

      // only execute if the SQL is not empty, null and is not just a bunch of
      // spaces, tabs, CR etc.
      if (!Utils.isEmpty(sql) && !Const.onlySpaces(sql)) {
        String[] sqlStatements = sql.split(";");
        for (String statement : sqlStatements) {
          data.out.write('s');
          data.out.write(resolve(statement));
          if (isDetailed()) {
            logDetailed(resolve(statement));
          }
          data.out.write(';');
          data.out.newLine();
        }
      } else {
        data.out.write('s');
      }

      if (isDetailed()) {
        logDetailed(cmd);
      }
      data.out.write(cmdBuff.toString());
      data.out.newLine();

      for (int i = 0; i < data.bufferIndex; i++) {
        String buffer = data.rowBuffer[i];
        data.out.write(buffer);
        if (isRowLevel()) {
          logRowlevel(buffer);
        }
      }

      // wait for the prompt
      String error = data.in.discardRemainder();
      if (error != null) {
        throw new HopException(ERROR_LOADING_DATA + error);
      }
      // write an empty line, forces the flush of the stream
      data.out.writeLine("");

      // again...
      error = data.in.discardRemainder();
      if (error != null) {
        throw new HopException(ERROR_LOADING_DATA + error);
      }

      if (!meta.isCompatibilityDbVersionMode()) {
        // write an empty line, forces the flush of the stream
        data.out.writeLine("");

        // again...
        error = data.in.discardRemainder();
        if (error != null) {
          throw new HopException(ERROR_LOADING_DATA + error);
        }
      }

      if (isRowLevel()) {
        logRowlevel(Const.CR);
      }

      // reset the buffer pointer...
      //
      data.bufferIndex = 0;
    } catch (Exception e) {
      throw new HopException("An error occurred writing data to the MonetDB API (MAPI) process", e);
    }
  }

  protected void verifyDatabaseConnection() throws HopException {
    // Confirming Database Connection is defined.
    if (databaseMeta == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "MonetDBBulkLoaderMeta.GetSQL.NoConnectionDefined"));
    }
  }

  @Override
  public boolean init() {
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.database_component.fully_quote_sql", meta.isFullyQuoteSQL(),
            "hop.database_component.truncate_table", meta.isTruncate()));
    if (super.init()) {

      databaseMeta = getPipelineMeta().findDatabase(meta.getDbConnectionName(), variables);

      try {
        verifyDatabaseConnection();
      } catch (HopException ex) {
        logError(ex.getMessage());
        return false;
      }

      data.quote = resolve(meta.getFieldEnclosure());
      data.separator = resolve(meta.getFieldSeparator());

      String nulls = resolve(meta.getNullRepresentation());
      if (nulls == null) {
        data.nullrepresentation = "";
      } else {
        data.nullrepresentation = nulls;
      }
      data.newline = Const.CR;

      String encoding = resolve(meta.getEncoding());

      data.monetDateMeta = new ValueMetaDate("dateMeta");
      data.monetDateMeta.setConversionMask("yyyy/MM/dd");
      data.monetDateMeta.setStringEncoding(encoding);

      data.monetTimestampMeta = new ValueMetaDate("timestampMeta");
      data.monetTimestampMeta.setConversionMask("yyyy/MM/dd HH:mm:ss");
      data.monetTimestampMeta.setStringEncoding(encoding);

      data.monetTimeMeta = new ValueMetaDate("timeMeta");
      data.monetTimeMeta.setConversionMask("HH:mm:ss");
      data.monetTimeMeta.setStringEncoding(encoding);

      data.monetNumberMeta = new ValueMetaNumber("numberMeta");
      data.monetNumberMeta.setConversionMask("#.#");
      data.monetNumberMeta.setGroupingSymbol(",");
      data.monetNumberMeta.setDecimalSymbol(".");
      data.monetNumberMeta.setStringEncoding(encoding);

      data.bufferSize = Const.toIntExpanded(resolve(meta.getBufferSize()), 100000);
      ExecutionAttributes.merge(
          this,
          java.util.Map.of("hop.database_component.buffer_size_rows", (long) data.bufferSize));

      // Allocate the buffer
      //
      data.rowBuffer = new String[data.bufferSize];
      data.bufferIndex = 0;

      // Make sure our database connection settings are consistent with our dialog settings by
      // altering the connection with an updated answer depending on the dialog setting.
      databaseMeta.setQuoteAllFields(meta.isFullyQuoteSQL());

      // Schema-table combination...
      data.schemaTable =
          databaseMeta.getQuotedSchemaTableCombination(
              variables, meta.getSchemaName(), meta.getTableName());

      return true;
    }
    return false;
  }

  @Override
  public MonetDbBulkLoaderData getData() {
    return this.data;
  }

  protected MapiSocket getMonetDBConnection() throws Exception {
    if (this.meta == null) {
      throw new HopException("No metadata available to determine connection information from.");
    }
    String hostname = resolve(Const.NVL(databaseMeta.getHostname(), ""));
    String portnum = resolve(Const.NVL(databaseMeta.getPort(), ""));
    String user = resolve(Const.NVL(databaseMeta.getUsername(), ""));
    String password = Utils.resolvePassword(variables, Const.NVL(databaseMeta.getPassword(), ""));
    String db = resolve(Const.NVL(databaseMeta.getDatabaseName(), ""));

    return getMonetDBConnection(
        hostname, Integer.parseInt(portnum), user, password, db, getLogChannel());
  }

  protected static MapiSocket getMonetDBConnection(
      String host, int port, String user, String password, String db) throws Exception {
    return getMonetDBConnection(host, port, user, password, db, null);
  }

  protected static MapiSocket getMonetDBConnection(
      String host, int port, String user, String password, String db, ILogChannel log)
      throws Exception {
    MapiSocket mserver = new MapiSocket();
    mserver.setDatabase(db);
    mserver.setLanguage("sql");

    List<?> warnings = mserver.connect(host, port, user, password);
    if (warnings != null) {
      for (Object warning : warnings) {
        if (log != null && log.isBasic()) {
          log.logBasic("MonetDB connection warning: " + warning);
        }
      }
    } else {
      if (log != null && log.isDebug()) {
        log.logDebug("Successful MapiSocket connection to MonetDB established.");
      }
    }
    return mserver;
  }

  protected void executeSql(String query) throws Exception {
    if (this.meta == null) {
      throw new HopException("No metadata available to determine connection information from.");
    }
    String hostname = resolve(Const.NVL(databaseMeta.getHostname(), ""));
    String portnum = resolve(Const.NVL(databaseMeta.getPort(), ""));
    String user = resolve(Const.NVL(databaseMeta.getUsername(), ""));
    String password = Utils.resolvePassword(variables, Const.NVL(databaseMeta.getPassword(), ""));
    String db = resolve(Const.NVL(databaseMeta.getDatabaseName(), ""));

    executeSql(query, hostname, Integer.parseInt(portnum), user, password, db);
  }

  /*
   * executeSQL Uses the MonetDB API to create a new server connection and the associated buffered Reader and Writer to
   * execute a single query.
   *
   * @param Query string
   *
   * @param Host URI
   *
   * @param Numerical port
   *
   * @param Username for establishing the connection
   *
   * @param Password for establishing the connection
   *
   * @param database to connect to
   */
  protected static void executeSql(
      String query, String host, int port, String user, String password, String db)
      throws Exception {
    MapiSocket mserver = null;
    try {
      mserver = getMonetDBConnection(host, port, user, password, db);

      BufferedMCLReader in = mserver.getReader();
      BufferedMCLWriter out = mserver.getWriter();

      String error = in.discardRemainder();
      if (error != null) {
        throw new Exception("ERROR waiting for input reader: " + error);
      }

      // the leading 's' is essential, since it is a protocol
      // marker that should not be omitted, likewise the
      // trailing semicolon
      out.write('s');
      out.write(query);
      out.write(';');
      out.newLine();

      out.writeLine("");

      while (in.getLine() != null) {
        in.advance();
        LineType type = in.getLineType();

        // read till we get back to the prompt
        if (type == LineType.PROMPT) {
          break;
        }

        switch (type) {
          case ERROR, RESULT:
            break;
          default:
            // unknown, header, ...
            break;
        }
      }

    } finally {
      if (mserver != null) {
        mserver.close();
      }
    }
  }
}
