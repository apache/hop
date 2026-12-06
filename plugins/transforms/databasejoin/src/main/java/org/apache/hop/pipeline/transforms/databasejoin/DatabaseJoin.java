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

package org.apache.hop.pipeline.transforms.databasejoin;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageRelationalIoEmitter;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.databasejoin.cache.DatabaseCache;
import org.apache.hop.staticschema.util.SchemaDefinitionMapping;
import org.apache.hop.staticschema.util.SchemaDefinitionUtil;

/**
 * Use values from input streams to joins with values in a database. Freehand SQL can be used to do
 * this.
 */
public class DatabaseJoin extends BaseTransform<DatabaseJoinMeta, DatabaseJoinData> {

  private static final Class<?> PKG = DatabaseJoinMeta.class;

  private final ReentrantLock dbLock = new ReentrantLock();

  /**
   * Appends runtime output metadata to the given DatabaseJoinData object.
   *
   * @param data The DatabaseJoinData object to update.
   * @param addMeta The additional metadata to append.
   */
  private void appendRuntimeOutputMetadata(DatabaseJoinData data, IRowMeta addMeta) {
    if (data.outputMetadataInitialized || addMeta == null) {
      return;
    }

    for (int i = 0; i < addMeta.size(); i++) {
      IValueMeta valueMeta = addMeta.getValueMeta(i).clone();
      String valueName = valueMeta.getName();
      if (valueName == null || valueName.trim().isEmpty()) {
        valueName = "field" + (i + 1);
      }
      valueMeta.setName(valueName);
      valueMeta.setOrigin(getTransformName());
      data.outputRowMeta.addValueMeta(valueMeta);
    }
    data.outputMetadataInitialized = true;

    if (isDetailed()) {
      logDetailed(
          "Initialized Database Join runtime output metadata: " + data.outputRowMeta.toString());
    }
  }

  public DatabaseJoin(
      TransformMeta transformMeta,
      DatabaseJoinMeta meta,
      DatabaseJoinData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private void lookupValues(IRowMeta rowMeta, Object[] rowData) throws HopException {

    dbLock.lock();

    if (first) {
      first = false;

      data.outputRowMeta = rowMeta.clone();
      meta.getFields(
          data.outputRowMeta,
          getTransformName(),
          new IRowMeta[] {
            meta.getTableFields(this),
          },
          null,
          this,
          metadataProvider);
      // mark whether getFields populated runtime output meta (for stored procs it may defer to
      // runtime)
      data.outputMetadataInitialized = data.outputRowMeta.size() > rowMeta.size();

      data.lookupRowMeta = new RowMeta();

      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "DatabaseJoin.Log.CheckingRow")
                + rowMeta.getString(rowData));
      }

      DatabaseJoinMeta.SqlParameterSpec parameterSpec = data.parameterSpec;
      if (parameterSpec == null) {
        throw new HopTransformException(
            "Database Join SQL parameter specification is not initialized.");
      }
      data.keynrs = new int[parameterSpec.getParameterCount()];

      int positionalIndex = 0;
      for (int i = 0; i < parameterSpec.getParameterCount(); i++) {
        String parameterReference = parameterSpec.getParameterReferences().get(i);
        String sourceFieldName = parameterReference;
        if (sourceFieldName == null) {
          sourceFieldName = meta.getPositionalParameterFieldName(positionalIndex);
          positionalIndex++;
        }

        data.keynrs[i] = rowMeta.indexOfValue(sourceFieldName);
        if (data.keynrs[i] < 0) {
          throw new HopTransformException(
              BaseMessages.getString(PKG, "DatabaseJoin.Exception.FieldNotFound", sourceFieldName));
        }

        data.lookupRowMeta.addValueMeta(rowMeta.getValueMeta(data.keynrs[i]).clone());
      }
    }
    try {
      // Construct the parameters row...
      Object[] lookupRowData = new Object[data.lookupRowMeta.size()];
      for (int i = 0; i < data.keynrs.length; i++) {
        lookupRowData[i] = rowData[data.keynrs[i]];
      }

      List<Object[]> adds = getFromCacheOrFetch(lookupRowData);

      IRowMeta addMeta = data.db.getReturnRowMeta();

      // If we couldn't determine output fields at design time, derive them from the runtime
      // resultset
      appendRuntimeOutputMetadata(data, addMeta);

      // With a schema definition, the query's columns are put in its order and types
      if (meta.usesSchemaDefinition() && data.definitionMapping == null) {
        String definitionName = resolve(meta.getSchemaDefinition());
        data.definitionMapping =
            SchemaDefinitionMapping.of(
                definitionName,
                SchemaDefinitionUtil.declaredFields(metadataProvider, definitionName),
                addMeta);
      }
      int addSize = data.definitionMapping == null ? addMeta.size() : data.definitionMapping.size();
      if (data.definitionMapping != null) {
        // Convert every row before one goes out, so a value that can't be converted sends the
        // input row to the error stream without any output for it
        List<Object[]> mapped = new ArrayList<>();
        for (Object[] add : adds) {
          if (add != null && (meta.getRowLimit() == 0 || mapped.size() < meta.getRowLimit())) {
            mapped.add(data.definitionMapping.map(add));
          }
        }
        adds = mapped;
      }

      int counter = 0;
      for (Object[] add : adds) {
        if (add != null && (meta.getRowLimit() == 0 || counter < meta.getRowLimit())) {
          counter++;

          Object[] newRow = RowDataUtil.resizeArray(rowData, data.outputRowMeta.size());
          int newIndex = rowMeta.size();
          for (int i = 0; i < addSize; i++) {
            newRow[newIndex++] = add[i];
          }
          // we have to clone, otherwise we only get the last new value
          putRow(data.outputRowMeta, data.outputRowMeta.cloneRow(newRow));

          if (isRowLevel()) {
            logRowlevel(
                BaseMessages.getString(PKG, "DatabaseJoin.Log.PutoutRow")
                    + data.outputRowMeta.getString(newRow));
          }
        }
      }

      // Nothing found? Perhaps we have to put something out after all?
      if (counter == 0 && meta.isOuterJoin()) {
        if (data.notfound == null) {
          // Just return null values for all values...
          //
          data.notfound = new Object[addSize];
        }
        Object[] newRow = RowDataUtil.resizeArray(rowData, data.outputRowMeta.size());
        int newIndex = rowMeta.size();
        for (int i = 0; i < data.notfound.length; i++) {
          newRow[newIndex++] = data.notfound[i];
        }
        putRow(data.outputRowMeta, newRow);
      }

    } finally {
      dbLock.unlock();
    }
  }

  private List<Object[]> getFromCacheOrFetch(Object[] lookupRowData) throws HopDatabaseException {
    if (meta.isCached()) {
      List<Object[]> adds = data.cache.getRowsFromCache(data.lookupRowMeta, lookupRowData);
      if (adds != null) {
        return adds;
      } else {
        List<Object[]> fromDatabase = fetchFromDatabase(lookupRowData);
        data.cache.putRowsIntoCache(data.lookupRowMeta, lookupRowData, fromDatabase);
        return fromDatabase;
      }
    }
    return fetchFromDatabase(lookupRowData);
  }

  private List<Object[]> fetchFromDatabase(Object[] lookupRowData) throws HopDatabaseException {
    List<Object[]> result = new ArrayList<>();

    ResultSet rs = data.db.openQuery(data.pstmt, data.lookupRowMeta, lookupRowData);
    Object[] add = data.db.getRow(rs);
    while (add != null) {
      result.add(add);
      incrementLinesInput();
      add = data.db.getRow(rs);
    }
    data.db.closeQuery(rs);
    return result;
  }

  @Override
  public boolean processRow() throws HopException {

    boolean sendToErrorRow = false;
    String errorMessage = null;

    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...
      setOutputDone();
      return false;
    }

    try {
      lookupValues(getInputRowMeta(), r); // add new values to the row in rowset[0].

      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic(BaseMessages.getString(PKG, "DatabaseJoin.Log.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      if (isStopped()) {
        // The lookup was canceled because the pipeline stopped. The driver reports that as a
        // failed query, but this is a clean stop: no error, and no further rows.
        logDebug(e.getMessage());
        return false;
      }

      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {

        logError(
            BaseMessages.getString(PKG, "DatabaseJoin.Log.ErrorInTransformRunning")
                + e.getMessage(),
            e);
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(getInputRowMeta(), r, 1, errorMessage, null, "DBJOIN001");
      }
    }

    return true;
  }

  /**
   * Cancel the running prepared statement.
   *
   * <p>{@code Pipeline.stopTransform} marks this transform stopped before it calls this method, so
   * the stopped flag must not skip the cancel. {@code data.isCanceled} prevents a second cancel.
   * Cancel is skipped once the transform is disposed, because dispose has already closed the
   * statement and dropped the connection.
   *
   * <p>Do not hold {@code dbLock} across {@link Database#cancelStatement(java.sql.Statement)}.
   * {@code lookupValues} keeps that lock for the whole lookup, including {@code putRow}. A stopped
   * {@code putRow} calls {@code stopAll}, and {@code stopAll} holds the pipeline transform list
   * while it calls this method. Waiting for {@code dbLock} here deadlocks those two threads. JDBC
   * {@code Statement.cancel()} is safe to call from this stopping thread while the lookup thread is
   * blocked in the driver.
   */
  @Override
  public void stopRunning() throws HopException {
    if (data.isDisposed()) {
      return;
    }

    // Read the connection and statement without dbLock, then cancel outside any lock the lookup
    // thread holds. dispose() may clear these fields; a cancel of a statement that is already
    // closing is harmless compared with deadlocking the pipeline.
    Database database = data.db;
    PreparedStatement statement = data.pstmt;
    if (database != null && database.getConnection() != null && !data.isCanceled) {
      database.cancelStatement(statement);
      setStopped(true);
      data.isCanceled = true;
    }
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.transform.cache.enabled", meta.isCached());
    attributes.put("hop.transform.cache.capacity", (long) meta.getCacheSize());
    attributes.put("hop.transform.join.outer", meta.isOuterJoin());
    attributes.put("hop.transform.query.row_limit", (long) meta.getRowLimit());
    attributes.put(
        "hop.transform.query.parameter_count",
        (long) (meta.getParameters() == null ? 0 : meta.getParameters().size()));
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (super.init()) {

      if (Utils.isEmpty(meta.getConnection())) {
        logError(
            BaseMessages.getString(PKG, "DatabaseJoin.Init.ConnectionMissing", getTransformName()));
        return false;
      }
      dbLock.lock();
      try {
        DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
        if (databaseMeta == null) {
          logError(
              BaseMessages.getString(
                  PKG, "DatabaseJoin.Init.ConnectionMissing", getTransformName()));
          return false;
        }

        data.db = new Database(this, this, databaseMeta);

        try {
          data.db.connect();

          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "DatabaseJoin.Log.ConnectedToDB"));
          }

          String sql = meta.getEffectiveSql(variables);
          if (meta.isReplaceVariables()) {
            sql = resolve(sql);
          }

          // Parse SQL parameter spec (supports ?{name}) and prepare statement with prepared SQL
          DatabaseJoinMeta.SqlParameterSpec parameterSpec =
              DatabaseJoinMeta.parseSqlParameterSpec(sql, DatabaseJoinMeta.sqlSyntax(databaseMeta));
          data.parameterSpec = parameterSpec;
          String preparedSql = parameterSpec.getPreparedSql();

          // Prepare the SQL statement
          data.pstmt = data.db.prepareSql(preparedSql);
          if (isDebug()) {
            logDebug(BaseMessages.getString(PKG, "DatabaseJoin.Log.SQLStatement", preparedSql));
          }
          data.db.setQueryLimit(meta.getRowLimit());

          if (meta.isCached()) {
            data.cache = new DatabaseCache(meta.getCacheSize());
          }

          return true;
        } catch (HopException e) {
          logError(
              BaseMessages.getString(PKG, "DatabaseJoin.Log.DatabaseError") + e.getMessage(), e);
          if (data.db != null) {
            data.db.disconnect();
          }
        }
      } finally {
        dbLock.unlock();
      }
    }

    return false;
  }

  /**
   * Lineage: the sink recovers the tables the query reads by parsing it, as for Table input. Sent
   * at the end of the run, also when no row came in, and only when the query was prepared.
   */
  void emitRelationalLineage() {
    if (data.db == null || data.pstmt == null || data.parameterSpec == null) {
      return;
    }
    LineageRelationalIoEmitter.emitTransformRelationalRead(
        this,
        data.db.getDatabaseMeta(),
        data.parameterSpec.getPreparedSql(),
        null,
        null,
        getErrors() == 0,
        null);
  }

  @Override
  public void dispose() {
    dbLock.lock();
    try {
      emitRelationalLineage();
      if (data.pstmt != null) {
        data.db.closePreparedStatement(data.pstmt);
        data.pstmt = null;
      }
      super.dispose();
    } catch (HopDatabaseException e) {
      logError("Unexpected error closing statement : " + e.toString());
      setErrors(1);
      stopAll();
    } finally {
      if (data.db != null) {
        data.db.disconnect();
        data.db = null;
      }
      data.cache = null;
      dbLock.unlock();
    }
  }
}
