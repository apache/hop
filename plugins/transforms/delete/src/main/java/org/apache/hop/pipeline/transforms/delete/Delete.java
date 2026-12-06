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

package org.apache.hop.pipeline.transforms.delete;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.BatchSupport;
import org.apache.hop.core.database.batch.IBatchRowListener;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlColumns;
import org.apache.hop.core.database.dml.DmlPlan;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatements;
import org.apache.hop.core.database.dml.DmlSupport;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.exception.HopDatabaseBatchException;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Delete data in a database table. */
public class Delete extends BaseTransform<DeleteMeta, DeleteData> {
  private static final Class<?> PKG = DeleteMeta.class;
  private static final String CONST_DEL001 = "DEL001";

  /** A row of a recovered batch that the database refused. */
  private static final String CONST_DEL002 = "DEL002";

  /** A row of a recovered batch that was never sent to the database, which could not be asked. */
  private static final String CONST_DEL003 = "DEL003";

  public Delete(
      TransformMeta transformMeta,
      DeleteMeta meta,
      DeleteData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * @return the parameters of the DELETE for a row: its key values, in the order of the WHERE
   *     clause
   */
  private Object[] deleteParameters(Object[] row) {
    Object[] deleteRow = new Object[data.deleteParameterRowMeta.size()];
    int deleteIndex = 0;

    List<DeleteKeyField> keyFields = meta.getLookup().getFields();
    for (int i = 0; i < keyFields.size(); i++) {
      if (data.keynrs[i] >= 0) {
        deleteRow[deleteIndex] = row[data.keynrs[i]];
        deleteIndex++;
      }
      if (data.keynrs2[i] >= 0) {
        deleteRow[deleteIndex] = row[data.keynrs2[i]];
        deleteIndex++;
      }
    }
    return deleteRow;
  }

  private synchronized void deleteValues(IRowMeta rowMeta, Object[] row) throws HopException {
    // OK, now do the lookup.
    // We need the lookupvalues for that.
    Object[] deleteRow = deleteParameters(row);

    data.db.setValues(data.deleteParameterRowMeta, deleteRow, data.prepStatementDelete);

    if (isDebug()) {
      logDebug(
          BaseMessages.getString(
              PKG,
              "Delete.Log.SetValuesForDelete",
              data.deleteParameterRowMeta.getString(deleteRow),
              rowMeta.getString(row),
              meta.isUseBatchUpdate()));
    }

    data.db.insertRow(data.prepStatementDelete, data.batchMode, !data.useSavepoints);
    incrementLinesUpdated();
  }

  @Override
  public boolean processRow() throws HopException {
    boolean sendToErrorRow = false;
    String errorMessage = null;
    // Get row from input rowset & set row busy!
    Object[] r = getRow();
    // no more input to be expected...
    if (r == null) {
      if (data.recoveredBatches) {
        flushRecoveredBatchOrStop();
      }
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      // What's the output Row format?
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      data.schemaTable =
          databaseMeta.getQuotedSchemaTableCombination(
              this, meta.getLookup().getSchemaName(), meta.getLookup().getTableName());

      // Lineage: the table is affected, but a delete produces no columns — so no column schema.
      // lookup the values!
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "Delete.Log.CheckingRow") + getInputRowMeta().getString(r));
      }

      List<DeleteKeyField> keyFields = meta.getLookup().getFields();
      data.keynrs = new int[keyFields.size()];
      data.keynrs2 = new int[keyFields.size()];
      for (int i = 0; i < keyFields.size(); i++) {
        DeleteKeyField dlf = keyFields.get(i);
        data.keynrs[i] = getInputRowMeta().indexOfValue(dlf.getKeyStream());
        if (data.keynrs[i] < 0
            && // couldn't find field!
            !"IS NULL".equalsIgnoreCase(dlf.getKeyCondition())
            && // No field needed!
            !"IS NOT NULL".equalsIgnoreCase(dlf.getKeyCondition()) // No field needed!
        ) {
          throw new HopTransformException(
              BaseMessages.getString(PKG, "Delete.Exception.FieldRequired", dlf.getKeyStream()));
        }

        data.keynrs2[i] =
            (dlf.getKeyStream2() == null
                ? -1
                : getInputRowMeta().indexOfValue(dlf.getKeyStream2()));
        if (data.keynrs2[i] < 0
            && // couldn't find field!
            "BETWEEN".equalsIgnoreCase(dlf.getKeyCondition()) // 2 fields needed!
        ) {
          throw new HopTransformException(
              BaseMessages.getString(PKG, "Delete.Exception.FieldRequired", dlf.getKeyStream2()));
        }

        if (isDebug()) {
          logDebug(
              BaseMessages.getString(PKG, "Delete.Log.FieldInfo", dlf.getKeyStream())
                  + data.keynrs[i]);
        }
      }

      prepareDelete(getInputRowMeta());
      if (data.recoveredBatches) {
        createRecoveredBatch();
      }
    }

    if (data.recoveredBatches) {
      return processRecoveredRow(r);
    }

    try {
      IRowMeta inputRowMeta = getInputRowMeta();
      if (data.useSavepoints) {
        data.db.runInSavepoint(
            () -> {
              deleteValues(inputRowMeta, r);
              return null;
            });
        commitEveryCommitSize();
      } else {
        deleteValues(inputRowMeta, r);
      }
      // output the same rows of data, but with a copy of the metadata
      putRow(data.outputRowMeta, r);

      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic(BaseMessages.getString(PKG, "Delete.Log.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
      } else {
        logError(BaseMessages.getString(PKG, "Delete.Log.ErrorInTransform") + e.getMessage());
        setErrors(1);
        stopAll();
        // signal end to receiver(s)
        setOutputDone();
        return false;
      }

      if (sendToErrorRow) {
        // Simply add this row to the error row
        putError(getInputRowMeta(), r, 1, errorMessage, null, CONST_DEL001);
      }
    }

    return true;
  }

  /**
   * Processes a row with recovered batches: its DELETE goes into the batch, and the row is passed
   * on once the batch has run and is committed, see {@link #flushRecoveredBatch()}. A row whose key
   * can't be bound to the statement goes to the error hop, in its place among the rows of the
   * batch.
   *
   * @return false when the transform was stopped
   */
  private boolean processRecoveredRow(Object[] r) throws HopException {
    try {
      addToRecoveredBatch(getInputRowMeta(), r);
      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic(BaseMessages.getString(PKG, "Delete.Log.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        logError(BaseMessages.getString(PKG, "Delete.Log.ErrorInTransform") + e.getMessage());
        setErrors(1);
        stopAll();
        // signal end to receiver(s)
        setOutputDone();
        return false;
      }
      putErrorInOrder(r, e.toString(), null, CONST_DEL001);
    }

    // Outside the try above: a failed batch is about the rows in it, not about this row. The rows
    // waiting behind the batch count as well, so that memory stays at one commit size.
    if (data.pendingRows.size() >= data.commitSize && !flushRecoveredBatchOrStop()) {
      setOutputDone();
      return false;
    }
    return true;
  }

  /**
   * Adds the DELETE of a row to the recovered batch. The row waits in {@link
   * DeleteData#batchBuffer} until the batch has run.
   */
  private void addToRecoveredBatch(IRowMeta rowMeta, Object[] row) throws HopException {
    Object[] deleteRow = deleteParameters(row);
    if (data.multiRow) {
      // A multi-row batch binds its rows when it runs. Binding the row to the one-row statement
      // now finds a key that can't be bound when the row arrives, with the same error, as the
      // one-row batch does.
      data.db.setValues(data.deleteParameterRowMeta, deleteRow, data.prepStatementDelete);
    }
    data.batch.add(deleteRow, row);
    if (isDebug()) {
      logDebug(
          BaseMessages.getString(
              PKG,
              "Delete.Log.SetValuesForDelete",
              data.deleteParameterRowMeta.getString(deleteRow),
              rowMeta.getString(row),
              meta.isUseBatchUpdate()));
    }
    DeleteData.PendingRow pending = DeleteData.PendingRow.batched(row);
    data.batchBuffer.add(pending);
    data.pendingRows.add(pending);
  }

  /**
   * Passes a row on to the error hop, after the rows of a pending batch that came in before it.
   *
   * @param row the row as it came in
   */
  private void putErrorInOrder(
      Object[] row, String errorMessage, String errorFields, String errorCode)
      throws HopTransformException {
    if (data.batchBuffer.isEmpty()) {
      putError(getInputRowMeta(), row, 1L, errorMessage, errorFields, errorCode);
    } else {
      data.pendingRows.add(DeleteData.PendingRow.error(row, errorMessage, errorFields, errorCode));
    }
  }

  /**
   * Passes every pending row on in the order the rows came in: a failed row to the error hop, the
   * others to the output, each deleted row counted as updated. Empties the batch.
   */
  private void releasePendingRows() throws HopTransformException {
    for (DeleteData.PendingRow pending : data.pendingRows) {
      if (pending.isFailed()) {
        putError(
            getInputRowMeta(),
            pending.getRow(),
            1L,
            pending.getErrorMessage(),
            pending.getErrorFields(),
            pending.getErrorCode());
      } else {
        if (pending.isBatched()) {
          incrementLinesUpdated();
        }
        putRow(data.outputRowMeta, pending.getRow());
      }
    }
    clearPendingRows();
  }

  private void clearPendingRows() {
    data.pendingRows.clear();
    data.batchBuffer.clear();
  }

  /**
   * Creates the recovered batch on the DELETE statement, or a batch of DELETE statements of several
   * rows when they are asked for and possible, see {@link #multiRowSpec()} and {@link
   * #multiRowPlan(DmlSpec)}. Some drivers (DuckDB) close the statement when a batch fails; the
   * batch then prepares it again.
   */
  private void createRecoveredBatch() throws HopException {
    DmlSpec spec = multiRowSpec();
    DmlPlan plan = spec == null ? null : multiRowPlan(spec);
    if (plan != null) {
      data.multiRow = true;
      data.batch = MultiRowBatch.of(data.db, new DeleteStatements(plan, spec), data.batchSupport);
      return;
    }
    String sql = data.deleteSql;
    data.batch =
        RecoverableBatch.of(
                data.db,
                data.prepStatementDelete,
                (statement, bindRow) ->
                    data.db.setValues(data.deleteParameterRowMeta, bindRow, statement),
                data.batchSupport)
            .withStatementFactory(
                () -> {
                  PreparedStatement again = data.db.getConnection().prepareStatement(sql);
                  data.prepStatementDelete = again;
                  return again;
                });
  }

  /**
   * The DELETE of several rows, made on the first row: its key columns, with their types when the
   * dialect casts them. Null to delete one row per statement, when several aren't asked for (rows
   * per statement and the commit size both above 1), when a key condition is not "=" on a column of
   * its own, or when the connection has no transactions to recover a failed statement with; the
   * detailed log then says why.
   */
  private DmlSpec multiRowSpec() {
    int asked = meta.getRowsPerStatement(this);
    if (asked <= 1) {
      return null;
    }
    List<String> keyColumns = new ArrayList<>();
    String reason;
    if (data.commitSize <= 1) {
      reason = BaseMessages.getString(PKG, "Delete.Log.OneRowPerStatement.CommitSize");
    } else {
      reason = keyColumns(keyColumns);
    }
    if (reason == null) {
      try {
        if (!data.db.getDatabaseMetaData().supportsTransactions()) {
          reason = BaseMessages.getString(PKG, "Delete.Log.OneRowPerStatement.NoTransactions");
        }
      } catch (SQLException | HopDatabaseException e) {
        reason = e.getMessage();
      }
    }
    DmlSpec spec = null;
    if (reason == null) {
      DmlSyntax syntax = data.db.getDatabaseMeta().getIDatabase().getDmlSyntax();
      try {
        // A derived table of several key columns casts its parameters to the column types; an IN
        // list of one key column is never cast.
        List<DmlColumn> keys =
            syntax != null && syntax.castParameters() && keyColumns.size() > 1
                ? DmlColumns.fromTable(
                    data.db,
                    resolve(meta.getLookup().getSchemaName()),
                    resolve(meta.getLookup().getTableName()),
                    keyColumns)
                : keyColumns.stream().map(DmlColumn::of).toList();
        spec = DmlSpec.delete(data.schemaTable, keys);
      } catch (HopDatabaseException e) {
        // The DELETE of one row needs no column types, so it still runs.
        reason = e.getMessage();
      }
    }
    if (spec == null) {
      logOneRowPerStatement(asked, reason);
    }
    return spec;
  }

  /**
   * The plan of the DELETE statements of several rows; null to delete one row per statement, when
   * the dialect declares no DELETE of several rows or the connection rules it out (see {@link
   * DmlSupport}). The detailed log says which.
   *
   * <p>A DELETE of several rows only reports one count for all of them. Delete has no use for the
   * count of a row: it counts every row it ran as updated, also one whose key matched no row, and
   * passes it on. So the plan doesn't ask for a count per row.
   */
  private DmlPlan multiRowPlan(DmlSpec spec) {
    int asked = meta.getRowsPerStatement(this);
    // A flush never holds more than a commit's worth of rows.
    int rows = Math.min(asked, data.commitSize);
    String reason;
    try {
      DmlPlan plan =
          DmlSupport.planStatements(
              data.db.getDatabaseMeta(),
              data.db.getDatabaseMetaData(),
              spec,
              resolve(meta.getLookup().getSchemaName()),
              resolve(meta.getLookup().getTableName()),
              new DmlSupport.Options(null, rows, false),
              this);
      if (plan.isSupported() && plan.getRowsPerStatement() > 1) {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "Delete.Log.RowsPerStatement",
                  String.valueOf(plan.getRowsPerStatement()),
                  plan.getNote() == null ? "" : ": " + plan.getNote()));
        }
        return plan;
      }
      reason = plan.isSupported() ? plan.getNote() : plan.getUnsupportedReason();
    } catch (HopDatabaseException e) {
      reason = e.getMessage();
    }
    logOneRowPerStatement(asked, reason);
    return null;
  }

  private void logOneRowPerStatement(int asked, String reason) {
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "Delete.Log.OneRowPerStatement", String.valueOf(asked), Const.NVL(reason, "")));
    }
  }

  /**
   * Collects the key columns of a DELETE of several rows.
   *
   * @param keyColumns receives the key columns, in key order
   * @return why the keys can't go into a DELETE of several rows, or null when they can
   */
  private String keyColumns(List<String> keyColumns) {
    List<DeleteKeyField> keyFields = meta.getLookup().getFields();
    Set<String> names = new HashSet<>();
    for (int i = 0; i < keyFields.size(); i++) {
      DeleteKeyField keyField = keyFields.get(i);
      String column = keyField.getKeyLookup();
      if (!"=".equals(Const.NVL(keyField.getKeyCondition(), "").trim())) {
        return BaseMessages.getString(
            PKG,
            "Delete.Log.OneRowPerStatement.Condition",
            column,
            Const.NVL(keyField.getKeyCondition(), ""));
      }
      if (data.keynrs[i] < 0 || data.keynrs2[i] >= 0) {
        return BaseMessages.getString(PKG, "Delete.Log.OneRowPerStatement.Fields", column);
      }
      if (Utils.isEmpty(column) || !names.add(column.toUpperCase(Locale.ROOT))) {
        return BaseMessages.getString(PKG, "Delete.Log.OneRowPerStatement.SameColumn", column);
      }
      keyColumns.add(column);
    }
    if (keyColumns.isEmpty()) {
      return BaseMessages.getString(PKG, "Delete.Log.OneRowPerStatement.NoKey");
    }
    return null;
  }

  /**
   * The statements of a multi-row batch. The statement of one row is the DELETE Delete always runs,
   * bound as it always is: a row that runs on its own (the rest of a batch, or a row of a failed
   * statement run again) runs exactly the statement of a one-row batch, and a row the database
   * refuses carries the same error. Its parameters are the key values in key order, the bind row of
   * the statements of several rows.
   */
  private final class DeleteStatements implements MultiRowBatch.IStatements {
    private final DmlStatements statements;

    private DeleteStatements(DmlPlan plan, DmlSpec spec) throws HopDatabaseException {
      this.statements = DmlStatements.of(data.db, plan, spec, data.deleteParameterRowMeta);
      if (isDetailed()) {
        logDetailed(
            "Setting delete preparedStatement of "
                + plan.getRowsPerStatement()
                + " rows to ["
                + statements.statement(plan.getRowsPerStatement()).getSql()
                + "]");
      }
    }

    @Override
    public int getRowsPerStatement() {
      return statements.getRowsPerStatement();
    }

    @Override
    public PreparedStatement prepare(int rows) throws SQLException, HopDatabaseException {
      return rows == 1
          ? data.db.getConnection().prepareStatement(data.deleteSql)
          : statements.prepare(rows);
    }

    @Override
    public void bind(PreparedStatement statement, int rows, int row, Object[] bindRow)
        throws HopDatabaseException {
      if (rows == 1) {
        data.db.setValues(data.deleteParameterRowMeta, bindRow, statement);
      } else {
        statements.bind(statement, rows, row, bindRow);
      }
    }

    @Override
    public Object keyOf(Object[] bindRow) {
      return statements.keyOf(bindRow);
    }

    @Override
    public boolean isOneCountPerRow() {
      return false;
    }

    @Override
    public long getMaxStatementBytes() {
      return statements.getMaxStatementBytes();
    }

    @Override
    public long estimateBytes(Object[] bindRow) {
      return statements.estimateBytes(bindRow);
    }
  }

  /**
   * Runs the recovered batch, stopping the transform when that fails.
   *
   * @return false when the transform was stopped
   */
  private boolean flushRecoveredBatchOrStop() {
    try {
      flushRecoveredBatch();
      return true;
    } catch (HopException e) {
      logError(BaseMessages.getString(PKG, "Delete.Log.ErrorInTransform"), e);
      setErrors(1);
      stopAll();
      return false;
    }
  }

  /**
   * Runs and commits the recovered batch, then passes every pending row on in the order the rows
   * came in. With an error hop the connection's batch failure contract tells which rows of a failed
   * batch the database refused: they go to the error hop, the others are committed and go to the
   * output, each exactly once. Without an error hop a failed batch is rolled back, none of the
   * pending rows is passed on, and the failure is thrown.
   */
  private void flushRecoveredBatch() throws HopException {
    if (data.batch == null || data.batch.isEmpty()) {
      return;
    }
    data.settledRows = 0;
    try {
      if (getTransformMeta().isDoingErrorHandling()) {
        data.batch.flush(recoveredBatchListener());
      } else {
        data.batch.flushOrFail(recoveredBatchListener());
      }
    } catch (HopDatabaseBatchException e) {
      clearPendingRows();
      throw new HopDatabaseBatchException(
          BaseMessages.getString(PKG, "Delete.Exception.BatchFailed", data.schemaTable), e);
    } catch (HopException e) {
      clearPendingRows();
      throw e;
    } finally {
      if (data.batch instanceof RecoverableBatch recoverable) {
        data.prepStatementDelete = recoverable.getStatement();
      }
    }
    releasePendingRows();
  }

  /**
   * Settles the rows of {@link DeleteData#batchBuffer}: the batch gives every row its verdict once,
   * in the order the rows were added. {@link #releasePendingRows()} passes them on afterwards.
   */
  private IBatchRowListener recoveredBatchListener() {
    return new IBatchRowListener() {
      @Override
      public void rowWritten(Object[] outputRow) {
        data.settledRows++;
      }

      @Override
      public void rowRejected(Object[] outputRow, String message, boolean attempted) {
        data.batchBuffer
            .get(data.settledRows++)
            .fail(message, null, attempted ? CONST_DEL002 : CONST_DEL003);
      }

      @Override
      public void rowNotBound(Object[] outputRow, HopDatabaseException error) {
        // A key that can't be bound, found by a multi-row batch when it runs. Delete binds every
        // row when it arrives, so this is not expected; the row goes where it would have gone then.
        data.batchBuffer.get(data.settledRows++).fail(error.toString(), null, CONST_DEL001);
      }
    };
  }

  /**
   * At the end of a single-threaded iteration, and when the transform is disposed: runs what waits
   * in the recovered batch, or drops it when the transform failed or was stopped, so that no row is
   * deleted that is not passed on.
   */
  private void flushOrDiscardRecoveredBatch() throws HopException {
    if (data.batch == null) {
      return;
    }
    if (getErrors() > 0 || isStopped()) {
      int dropped = data.batch.discard().size();
      clearPendingRows();
      if (dropped > 0) {
        logError(BaseMessages.getString(PKG, "Delete.Log.BatchDiscarded", String.valueOf(dropped)));
      }
      return;
    }
    flushRecoveredBatch();
  }

  // Lookup certain fields in a table
  public void prepareDelete(IRowMeta rowMeta) throws HopDatabaseException {
    DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);

    data.deleteParameterRowMeta = new RowMeta();
    String sql = "DELETE FROM " + data.schemaTable + Const.CR;

    sql += "WHERE ";
    List<DeleteKeyField> keyFields = meta.getLookup().getFields();

    for (int i = 0; i < keyFields.size(); i++) {
      DeleteKeyField dlkf = keyFields.get(i);
      if (i != 0) {
        sql += "AND   ";
      }
      sql += databaseMeta.quoteField(dlkf.getKeyLookup());
      if ("BETWEEN".equalsIgnoreCase(dlkf.getKeyCondition())) {
        sql += " BETWEEN ? AND ? ";
        data.deleteParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(dlkf.getKeyStream()));
        data.deleteParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(dlkf.getKeyStream2()));
      } else if ("IS NULL".equalsIgnoreCase(dlkf.getKeyCondition())
          || "IS NOT NULL".equalsIgnoreCase(dlkf.getKeyCondition())) {
        sql += " " + dlkf.getKeyCondition() + " ";
      } else {
        sql += " " + dlkf.getKeyCondition() + " ? ";
        data.deleteParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(dlkf.getKeyStream()));
      }
    }

    try {
      if (isDetailed()) {
        logDetailed("Setting delete preparedStatement to [" + sql + "]");
      }
      data.deleteSql = databaseMeta.stripCR(sql);
      data.prepStatementDelete = data.db.getConnection().prepareStatement(data.deleteSql);
    } catch (SQLException ex) {
      throw new HopDatabaseException(
          "Unable to prepare statement for SQL statement [" + sql + "]", ex);
    }
  }

  /**
   * Commits when the commit size is reached, for rows that run behind a savepoint: those don't let
   * {@link Database#insertRow} commit, since a commit inside the savepoint section would end it.
   */
  private void commitEveryCommitSize() throws HopException {
    data.rowsSinceCommit++;
    if (data.rowsSinceCommit >= data.commitSize) {
      data.db.commit();
      data.rowsSinceCommit = 0;
    }
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.transform.db.batch_configured", meta.isUseBatchUpdate());
    attributes.put("hop.transform.db.commit_size", (long) meta.getCommitSize(this));
    attributes.put(
        "hop.transform.db.rows_per_statement_configured", (long) meta.getRowsPerStatement(this));
    if (meta.getLookup() != null && meta.getLookup().getFields() != null) {
      attributes.put("hop.transform.delete.key_count", (long) meta.getLookup().getFields().size());
    }
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (super.init()) {
      if (Utils.isEmpty(meta.getConnection())) {
        logError(BaseMessages.getString(PKG, "Delete.Init.ConnectionMissing", getTransformName()));
        return false;
      }

      DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      if (databaseMeta == null) {
        logError(BaseMessages.getString(PKG, "Delete.Init.ConnectionMissing", getTransformName()));
        return false;
      }

      data.db = new Database(this, variables, databaseMeta);
      try {
        data.db.connect();
        if (isDetailed()) {
          logDetailed(BaseMessages.getString(PKG, "Delete.Log.ConnectedToDB"));
        }

        data.commitSize = meta.getCommitSize(this);
        data.db.setCommit(data.commitSize);

        // How a failed batch is handled on this connection. Only a contract validated against the
        // database (or chosen on the connection) recovers batches with RecoverableBatch; every
        // other connection keeps the handling below, exactly as it always was.
        data.batchSupport = BatchSupport.of(databaseMeta.getIDatabase(), this);
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(PKG, "Delete.Log.BatchSupport", data.batchSupport.describe()));
        }
        data.recoveredBatches =
            data.batchSupport.isRecovered()
                && meta.isUseBatchUpdate()
                && data.commitSize > 0
                && !data.db.isAutoCommit()
                && data.db.getUseBatchInsert(true);

        if (data.recoveredBatches) {
          // Batching stays on with an error hop, without a savepoint per row: the contract tells
          // which rows of a failed batch were refused.
          data.useSavepoints = false;
          data.batchMode = false;
        } else {
          data.useSavepoints =
              data.db.isUsingRowSavepoints(getTransformMeta().isDoingErrorHandling());
          // A failed row in a batch can't be undone on its own: with savepoints, no batch.
          data.batchMode = meta.isUseBatchUpdate() && !data.useSavepoints;
          if (meta.isUseBatchUpdate() && data.useSavepoints) {
            logBasic(BaseMessages.getString(PKG, "Delete.Log.BatchOffForErrorHandling"));
          }
        }
        return true;
      } catch (HopException ke) {
        logError(BaseMessages.getString(PKG, "Delete.Log.ErrorOccurred") + ke.getMessage());
        setErrors(1);
        stopAll();
      }
    }
    return false;
  }

  @Override
  public void batchComplete() throws HopException {
    if (data.recoveredBatches) {
      flushOrDiscardRecoveredBatch();
    }
    commitBatch(false);
  }

  @Override
  public void dispose() {
    if (data.recoveredBatches && data.db != null) {
      try {
        flushOrDiscardRecoveredBatch();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "Delete.Log.ErrorInTransform"), e);
        setErrors(1);
      } finally {
        if (data.batch instanceof MultiRowBatch) {
          // The statements of several rows are the batch's own; the one-row statement Delete
          // prepared itself is closed below.
          data.batch.close();
        }
      }
    }
    commitBatch(true);
    super.dispose();
  }

  private void commitBatch(boolean dispose) {
    if (data.db != null) {
      try {
        if (!data.db.isAutoCommit()) {
          if (getErrors() == 0) {
            if (dispose) {
              data.db.emptyAndCommit(data.prepStatementDelete, data.batchMode);
              data.prepStatementDelete = null;
            } else {
              data.db.commit();
            }
          } else {
            data.db.rollback();
          }
        }
        if (dispose && data.prepStatementDelete != null) {
          data.db.closePreparedStatement(data.prepStatementDelete);
          data.prepStatementDelete = null;
        }
      } catch (HopDatabaseException e) {
        logError(
            BaseMessages.getString(PKG, "Delete.Log.UnableToCommitUpdateConnection")
                + data.db
                + "] :"
                + e);
        setErrors(1);
      } finally {
        if (dispose) {
          data.db.disconnect();
          data.db = null;
        }
      }
    }
  }
}
