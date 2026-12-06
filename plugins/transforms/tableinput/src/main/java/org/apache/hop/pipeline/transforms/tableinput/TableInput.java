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

package org.apache.hop.pipeline.transforms.tableinput;

import java.net.ConnectException;
import java.net.UnknownHostException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageRelationalIoEmitter;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.jetbrains.annotations.Nullable;

/** Reads information from a database table by using freehand SQL */
public class TableInput extends BaseTransform<TableInputMeta, TableInputData> {
  private static final Class<?> PKG = TableInputMeta.class;

  public TableInput(
      TransformMeta transformMeta,
      TableInputMeta meta,
      TableInputData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * Drain every incoming hop and concatenate the rows into one parameter list (legacy {@code IN
   * (?,?,?)}).
   */
  private RowMetaAndData readAllParameterRows() throws HopException {
    IRowMeta parametersMeta = new RowMeta();
    Object[] parametersData = {};

    Object[] rowData = getRow();
    while (rowData != null) {
      IRowMeta rowMeta = getInputRowMeta();
      parametersData =
          TableInputParameters.append(parametersMeta, parametersData, rowMeta, rowData);
      rowData = getRow();
    }

    return new RowMetaAndData(parametersMeta, parametersData);
  }

  @Override
  public boolean processRow() throws HopException {
    if (first) { // we just got started
      first = false;

      Object[] parameters;
      IRowMeta parametersMeta;

      if (meta.isExecuteEachInputRow()) {
        if (isDetailed()) {
          logDetailed("Reading a parameter row from incoming hops");
        }
        parameters = getRow();
        parametersMeta = getInputRowMeta();
        if (parameters == null || parametersMeta == null || parametersMeta.isEmpty()) {
          setOutputDone();
          return false;
        }
      } else {
        if (isDetailed()) {
          logDetailed("Reading all parameter rows from incoming hops");
        }

        // Legacy sequencing contract (2.19): when there is no info stream (empty lookup) and no
        // named parameters, the incoming rows are not parameters at all. They are only consumed
        // so an upstream "header" transform can complete before the extraction runs. Consuming
        // them as parameter rows would bind them to a statement without placeholders (ORA-17003 on
        // Oracle). Drain them without collecting.
        //
        if (Utils.isEmpty(meta.getLookup()) && !meta.isUseNamedParameters()) {
          String resolved;
          try {
            resolved = resolveSql();
          } catch (HopException e) {
            logError("Could not get SQL: " + e.getMessage());
            setErrors(1);
            stopAll();
            return false;
          }
          if (TableInputSql.countPositionalPlaceholders(resolved) == 0) {
            while (getRow() != null) {
              // consume the sequencing row(s); nothing is bound
            }
            parameters = new Object[] {};
            parametersMeta = new RowMeta();
          } else {
            RowMetaAndData assembled = readAllParameterRows();
            parameters = assembled.getData();
            parametersMeta = assembled.getRowMeta();
          }
        } else {
          RowMetaAndData assembled = readAllParameterRows();
          parameters = assembled.getData();
          parametersMeta = assembled.getRowMeta();
        }

        if (parameters == null) {
          parameters = new Object[] {};
        }
        if (parametersMeta == null) {
          parametersMeta = new RowMeta();
        }
        if (!Utils.isEmpty(meta.getLookup()) && parametersMeta.isEmpty()) {
          throw new HopException(
              "Expected to read parameters from incoming hops (Insert data from transform: "
                  + meta.getLookup()
                  + ") but none were found.");
        }
      }
      if (parameters != null && !parametersMeta.isEmpty() && isDetailed()) {
        logDetailed("Query parameters found = " + parametersMeta.getString(parameters));
      }

      boolean success = doQuery(parametersMeta, parameters);
      if (!success) {
        return false;
      }
    } else {
      if (data.thisRow != null) { // We can expect more rows
        try {
          data.nextRow = readConvertedRow(false);
        } catch (HopDatabaseException e) {
          if (e.getCause() instanceof SQLException && isStopped()) {
            // This exception indicates we tried reading a row after the statement
            // (for this transform) was canceled.
            // This is expected and ok so do not pass the exception up.
            //
            logDebug(e.getMessage());
            return false;
          } else {
            logError("Error reading row from database result set: " + e.getMessage());
            if (isDebug()) {
              logDebug(Const.getStackTracker(e));
            }
            setErrors(1);
            throw e;
          }
        }
        if (data.nextRow != null) {
          incrementLinesInput();
        }
      }
    }

    if (data.thisRow == null) { // Finished reading?
      Boolean done = determineDoneReading();
      if (done == null) {
        return false;
      }
      if (done) {
        setOutputDone(); // signal end to receiver(s)
        return false; // end of data or error.
      }
    } else {
      putRow(data.rowMeta, data.thisRow); // fill the rowset(s). (wait for empty)
      data.thisRow = data.nextRow;

      if (checkFeedback(getLinesInput()) && isBasic()) {
        logBasic("linenr " + getLinesInput());
      }
    }

    return true;
  }

  private @Nullable Boolean determineDoneReading() throws HopException {
    boolean done = false;
    if (meta.isExecuteEachInputRow()) {
      Object[] nextRow = getRow();
      if (nextRow == null) {
        done = true;
      } else {
        closePreviousResult();

        boolean success = doQuery(getInputRowMeta(), nextRow);
        if (!success) {
          return null;
        }

        if (data.thisRow != null) {
          putRow(data.rowMeta, data.thisRow); // fill the rowset(s). (wait for empty)
          data.thisRow = data.nextRow;

          if (checkFeedback(getLinesInput()) && isBasic()) {
            logBasic("linenr " + getLinesInput());
          }
        }
      }
    } else {
      done = true;
    }
    return done;
  }

  private void closePreviousQuery() throws HopDatabaseException {
    if (data.db != null) {
      data.db.closeQuery(data.rs);
    }
    data.keepingStatement = false;
  }

  /**
   * Before the query for the next input row: when the previous one kept its prepared statement,
   * only its result set is closed so the statement can be executed again; otherwise everything is
   * closed as before.
   */
  private void closePreviousResult() throws HopDatabaseException {
    if (!data.keepingStatement) {
      closePreviousQuery();
      return;
    }
    if (data.rs != null) {
      try {
        data.rs.close();
      } catch (SQLException e) {
        throw new HopDatabaseException("Couldn't close the result set of the previous query", e);
      }
      data.rs = null;
    }
  }

  private String resolveSql() throws HopException {
    String sql = meta.getEffectiveSql(variables);
    if (meta.isVariableReplacementActive()) {
      sql = resolve(sql);
    }
    return sql;
  }

  /**
   * Applies the partitioning slice (when configured) to the user SQL: the query becomes {@code
   * (sql) hop_part WHERE <slice>} so this transform copy reads only its own range. Returns the
   * original SQL when partitioning is not configured.
   */
  private String applyPartitionSlice(String sql) throws HopException {
    if (data.partitionSlice == null) {
      return sql;
    }
    return data.partitionSlice.buildQuery(TableInputPartitioning.trimSql(sql));
  }

  private boolean doQuery(IRowMeta parametersMeta, Object[] parameters) throws HopException {
    boolean success = true;

    // Open the query with the optional parameters received from the source transforms.
    String sql;
    try {
      sql = resolveSql();
      sql = applyPartitionSlice(sql);
    } catch (HopException e) {
      logError("Could not get SQL: " + e.getMessage());
      setErrors(1);
      stopAll();
      return false;
    }

    TableInputSql.Bound bound;
    try {
      bound = TableInputSql.prepare(meta.isUseNamedParameters(), sql, parametersMeta, parameters);
    } catch (HopException e) {
      logError(e.getMessage());
      setErrors(1);
      stopAll();
      return false;
    }
    sql = bound.getJdbcSql();
    IRowMeta boundMeta = bound.getParameterMeta();
    Object[] boundData = bound.getParameterData();

    if (isDetailed()) {
      logDetailed("SQL query : " + sql);
    }

    try {
      if (boundMeta == null || boundMeta.isEmpty()) {
        data.rs = data.db.openQuery(sql, null, null, ResultSet.FETCH_FORWARD, false);
      } else if (meta.isExecuteEachInputRow()) {
        // The same SQL runs once per input row: keep the prepared statement and only bind the
        // next row's parameters.
        data.keepingStatement = true;
        data.rs =
            data.db.openQueryKeepingStatement(
                sql, boundMeta, boundData, ResultSet.FETCH_FORWARD, false);
      } else {
        data.rs = data.db.openQuery(sql, boundMeta, boundData, ResultSet.FETCH_FORWARD, false);
      }
    } catch (HopDatabaseException ex) {
      if (stoppedDuringQuery(ex)) {
        return false;
      }
      Throwable root = ex.getCause();
      if (root instanceof SQLException) {
        logError(
            "SQL query failed. Please verify the SQL syntax and referenced tables/columns: "
                + ex.getMessage());
      } else {
        logError("Failed to execute query: " + ex.getMessage());
      }
      if (isDebug()) {
        logDebug(Const.getStackTracker(ex));
      }
      setErrors(1);
      stopAll();
      return false;
    }

    if (data.rs == null) {
      logError("Couldn't open Query. Please verify the SQL syntax: " + sql);
      setErrors(1);
      stopAll();
      success = false;
    } else {
      // Keep the metadata
      data.jdbcRowMeta = data.db.getReturnRowMeta();
      data.specifiedMapping = null;
      try {
        if (meta.isSpecifyFields()) {
          if (data.specifiedRowMeta == null) {
            data.specifiedRowMeta =
                meta.createSpecifiedRowMeta(getTransformName(), this, getMetadataProvider());
          }
          data.rowMeta = data.specifiedRowMeta.clone();
          data.specifiedMapping =
              meta.createSpecifiedMapping(
                  data.jdbcRowMeta,
                  data.rowMeta,
                  meta.isValidateSpecifiedFields(),
                  meta.usesSchemaDefinition() ? resolve(meta.getSchemaDefinition()) : null);
        } else {
          data.rowMeta = data.jdbcRowMeta;
        }
      } catch (HopException e) {
        logError(e.getMessage());
        setErrors(1);
        stopAll();
        return false;
      }

      // Set the origin on the row metadata...
      if (data.rowMeta != null) {
        for (IValueMeta valueMeta : data.rowMeta.getValueMetaList()) {
          valueMeta.setOrigin(getTransformName());
        }
      }

      // Lineage: the SQL's source tables are recovered by the sink (parsed); the return row meta
      // gives the read column schema.
      LineageRelationalIoEmitter.emitTransformRelationalRead(
          this, data.db.getDatabaseMeta(), sql, null, data.rowMeta, true, null);

      // Get the first row...
      try {
        data.thisRow = readConvertedRow(true);
        if (data.thisRow != null) {
          incrementLinesInput();
          data.nextRow = readConvertedRow(true);
          if (data.nextRow != null) {
            incrementLinesInput();
          }
        }
      } catch (HopDatabaseException ex) {
        if (stoppedDuringQuery(ex)) {
          return false;
        }
        logError("Error reading rows from query result: " + ex.getMessage());
        if (isDebug()) {
          logDebug(Const.getStackTracker(ex));
        }
        setErrors(1);
        stopAll();
        return false;
      }

      if (isRowLevel()) {
        logRowlevel("SQL statement executed: " + sql);
        if (data.rowMeta != null) {
          logRowlevel("Columns returned: " + Arrays.toString(data.rowMeta.getFieldNames()));
        }
      }
    }
    return success;
  }

  @Override
  public void dispose() {
    if (isBasic()) {
      logBasic("Finished reading query, closing connection.");
    }
    try {
      closePreviousQuery();
    } catch (HopException e) {
      logError("Unexpected error closing query: " + e.getMessage());
      if (isDebug()) {
        logDebug(Const.getStackTracker(e));
      }
      setErrors(1);
      stopAll();
    } finally {
      if (data.db != null) {
        data.db.disconnect();
        data.db = null;
      }
    }

    super.dispose();
  }

  /**
   * A cancel while the statement is executing surfaces as a database exception. The pipeline has
   * already been stopped, so this is not a failed query.
   *
   * @return {@code true} when the exception should end the transform without an error
   */
  private boolean stoppedDuringQuery(HopDatabaseException ex) {
    if (!isStopped()) {
      return false;
    }
    // Same handling as a cancel caught while reading later rows in processRow().
    logDebug(ex.getMessage());
    return true;
  }

  /**
   * Cancel the open query.
   *
   * <p>{@code Pipeline.stopTransform} marks this transform stopped before it calls this method, so
   * the stopped flag must not skip the cancel. {@code data.isCanceled} prevents a second cancel. A
   * disposed transform has already closed the connection.
   *
   * <p>{@code doQuery} does not hold this transform's monitor, so the cancel below is not waiting
   * on a lock the query thread holds. Do not add one: {@code stopAll} keeps the pipeline transform
   * list locked while it calls this method, and a stopped {@code putRow} calls {@code stopAll}.
   */
  @Override
  public synchronized void stopRunning() throws HopException {
    if (data.isDisposed()) {
      return;
    }

    setStopped(true);

    if (data.db != null && data.db.getConnection() != null && !data.isCanceled) {
      data.db.cancelQuery();
      data.isCanceled = true;
    }
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.table_input.execute_each_row",
                meta.isExecuteEachInputRow(),
                "hop.table_input.named_parameters",
                meta.isUseNamedParameters(),
                "hop.table_input.specify_fields",
                meta.isSpecifyFields(),
                "hop.table_input.configured_field_count",
                (long) (meta.getFields() == null ? 0 : meta.getFields().size())));

    if (super.init()) {
      // Verify some basic things first...
      //
      boolean passed = true;
      if (Utils.isEmpty(meta.getSql()) && Utils.isEmpty(meta.getSqlFromFile())) {
        logError(BaseMessages.getString(PKG, "TableInput.Exception.SQLIsNeeded"));
        passed = false;
      }

      if (meta.isSpecifyFields()
          && !meta.usesSchemaDefinition()
          && Utils.isEmpty(meta.getFields())) {
        logError(BaseMessages.getString(PKG, "TableInput.Exception.SpecifyFieldsEmpty"));
        passed = false;
      }

      if (meta.getConnection() == null) {
        logError(BaseMessages.getString(PKG, "TableInput.Exception.DatabaseConnectionsIsNeeded"));
        passed = false;
      }
      if (!passed) {
        return false;
      }

      data.infoStream = meta.getTransformIOMeta().getInfoStreams().get(0);
      if (meta.getLookup() != null) {
        // Set reference to input transform
        data.infoStream.setSubject(meta.getLookup());
      }

      DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      if (databaseMeta == null) {
        logError(
            "Relational database connection '"
                + meta.getConnection()
                + "' not found. Please verify the connection name in the transform configuration.");
        setErrors(1);
        return false;
      }

      data.db = new Database(this, this, databaseMeta);
      data.db.setQueryLimit(Const.toIntExpanded(resolve(meta.getRowLimit()), 0));

      // Parallel (partitioned) read: when all four jdbc_partition_* properties are set, this copy
      // reads only its own range of the partition column (Spark-compatible slices). The number of
      // transform copies should match jdbc_num_partitions; extra copies read an empty range.
      if (TableInputPartitioning.isPartitioningRequested(meta)
          && !TableInputPartitioning.isPartitioningConfigured(meta, variables)) {
        logError(
            "Incomplete or invalid JDBC partition configuration: all four options are required.");
        return false;
      }
      boolean fullRead = true;
      if (TableInputPartitioning.isPartitioningConfigured(meta, variables)) {
        int copies = getTransformMeta() != null ? getTransformMeta().getCopies(this) : 1;
        int configured = TableInputPartitioning.resolveNumPartitions(meta, variables);
        // A single copy reads the whole result without any partition predicate, matching the
        // classic non-partitioned behavior (the GUI dialog preview also runs a single copy).
        // Multiple copies are only restricted when there are fewer copies than configured
        // partitions (extra copies read empty ranges).
        if (copies == 1) {
          try {
            // Validate bounds even though no predicate is applied (single reader).
            TableInputPartitioning.resolveSlice(meta, variables, databaseMeta, 0);
          } catch (IllegalArgumentException e) {
            logError("Invalid JDBC partition configuration: " + e.getMessage());
            return false;
          }
          if (isDetailed()) {
            logDetailed(
                "JDBC partitioning configured but a single copy reads the whole result ("
                    + configured
                    + " partitions configured)");
          }
        } else {
          fullRead = false;
          if (copies < configured) {
            logError(
                "Table Input requires at least "
                    + configured
                    + " copies for the configured JDBC partitions; got "
                    + copies);
            return false;
          }
        }
      }
      if (TableInputPartitioning.isPartitioningConfigured(meta, variables) && !fullRead) {
        try {
          data.partitionSlice =
              TableInputPartitioning.resolveSlice(meta, variables, databaseMeta, getCopy());
          if (data.partitionSlice != null) {
            if (isDetailed()) {
              int copies = getTransformMeta() != null ? getTransformMeta().getCopies(this) : 1;
              logDetailed(
                  BaseMessages.getString(
                      PKG,
                      "TableInput.Log.PartitionedReadEnabled",
                      Integer.toString(getCopy()),
                      Integer.toString(copies),
                      String.valueOf(data.partitionSlice.getWhereClause())));
            }
          }
        } catch (IllegalArgumentException e) {
          logError("Invalid JDBC partition configuration: " + e.getMessage());
          return false;
        }
      }
      // Statement timeout is for transform dialog / pipeline preview only (Hop GUI sets preview).
      // Normal pipeline runs use JDBC driver default (0 = no explicit timeout on the statement).
      if (getPipeline() != null && getPipeline().isPreview()) {
        String raw =
            getVariable(
                Const.HOP_QUERY_PREVIEW_TIMEOUT,
                EnvUtil.getSystemProperty(Const.HOP_QUERY_PREVIEW_TIMEOUT, "0"));
        int statementQueryTimeoutSeconds = Math.max(0, Const.toInt(resolve(raw), 0));
        if (statementQueryTimeoutSeconds > 0) {
          data.db.setStatementQueryTimeoutSeconds(statementQueryTimeoutSeconds);
        }
      }

      try {
        data.db.connect();
        if (databaseMeta.isRequiringTransactionsOnQueries()) {
          data.db.setCommit(100); // needed for PGSQL it seems...
        }
        if (isDetailed()) {
          logDetailed("Connected to database...");
        }

        if (isDebug()) {
          logDebug(
              "Database connection details - hostname: "
                  + databaseMeta.getHostname()
                  + ", port: "
                  + databaseMeta.getPort()
                  + ", database: "
                  + databaseMeta.getDatabaseName());
        }

        return true;
      } catch (HopException e) {
        Throwable root = e.getCause();
        if (root instanceof UnknownHostException) {
          logError(
              "Database hostname could not be resolved. Please verify the hostname in the connection settings: "
                  + e.getMessage());
        } else if (root instanceof ConnectException) {
          logError(
              "Unable to connect to the database server. Please verify the hostname, port, and that the server is running: "
                  + e.getMessage());
        } else if (root instanceof SQLException) {
          logError(
              "Database connection failed. Please verify the connection credentials and database name: "
                  + e.getMessage());
        } else {
          logError(
              "An error occurred while connecting to the database, processing will be stopped: "
                  + e.getMessage());
        }
        if (isDebug()) {
          logDebug(Const.getStackTracker(e));
        }
        setErrors(1);
        stopAll();
      }
    }

    return false;
  }

  public boolean isWaitingForData() {
    return true;
  }

  private Object[] readConvertedRow(boolean firstRows) throws HopDatabaseException, HopException {
    Object[] jdbcRow = firstRows ? data.db.getRow(data.rs) : data.db.getRow(data.rs, false);
    return convertSpecifiedRow(jdbcRow);
  }

  private Object[] convertSpecifiedRow(Object[] jdbcRow) throws HopException {
    if (jdbcRow == null || data.specifiedMapping == null || data.rowMeta == null) {
      return jdbcRow;
    }
    Object[] output = RowDataUtil.allocateRowData(data.rowMeta.size());
    for (int i = 0; i < data.specifiedMapping.length; i++) {
      int sourceIndex = data.specifiedMapping[i];
      IValueMeta sourceMeta = data.jdbcRowMeta.getValueMeta(sourceIndex);
      IValueMeta targetMeta = data.rowMeta.getValueMeta(i);
      try {
        output[i] = targetMeta.convertData(sourceMeta, jdbcRow[sourceIndex]);
      } catch (HopValueException e) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "TableInput.Exception.SpecifiedFieldConversionError",
                targetMeta.getName(),
                e.getMessage()),
            e);
      }
    }
    return output;
  }
}
