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

package org.apache.hop.pipeline.transforms.update;

import com.google.common.annotations.VisibleForTesting;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.ArrayUtils;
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
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Update data in a database table, does NOT ever perform an insert. */
public class Update extends BaseTransform<UpdateMeta, UpdateData> {
  private static final Class<?> PKG = UpdateMeta.class;
  private static final String CONST_UPD001 = "UPD001";
  private static final String CONST_UPD002 = "UPD002";

  /** A row of a recovered batch that was never sent to the database, which could not be asked. */
  private static final String CONST_UPD003 = "UPD003";

  public static final String CONST_IS_NULL = "IS NULL";
  public static final String CONST_UPDATE_EXCEPTION_FIELD_REQUIRED =
      "Update.Exception.FieldRequired";
  public static final String CONST_IS_NOT_NULL = "IS NOT NULL";
  public static final String CONST_NULL = "= ~NULL";
  public static final String CONST_BETWEEN = "BETWEEN";

  /** "Compare in database": the new value of an update field is NULL. */
  private static final Long COMPARE_NULL = 0L;

  /** "Compare in database": the new value of an update field is set. */
  private static final Long COMPARE_SET = 1L;

  public Update(
      TransformMeta transformMeta,
      UpdateMeta meta,
      UpdateData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * @return the row for the output, or null when it goes to the error hop or waits in the batch
   */
  private synchronized Object[] lookupValues(IRowMeta rowMeta, Object[] row) throws HopException {
    Object[] outputRow = row;
    Object[] add;
    boolean batched = false;

    // Create the output row and copy the input values. add flag field!
    if (!Utils.isEmpty(meta.getIgnoreFlagField())) {

      outputRow = new Object[data.outputRowMeta.size()];
      if (rowMeta.size() >= 0) {
        System.arraycopy(row, 0, outputRow, 0, rowMeta.size());
      }
    }

    // OK, now do the lookup.
    // We need the lookup values for that.
    Object[] lookupRow = new Object[data.lookupParameterRowMeta.size()];
    int lookupIndex = 0;

    for (int i = 0; i < data.keynrs.length; i++) {
      if (data.keynrs[i] >= 0) {
        lookupRow[lookupIndex] = row[data.keynrs[i]];
        lookupIndex++;
      }
      if (data.keynrs2[i] >= 0) {
        lookupRow[lookupIndex] = row[data.keynrs2[i]];
        lookupIndex++;
      }
    }
    IRowMeta returnRowMeta = null;
    boolean lookup = isLookingUp();
    if (lookup) {
      data.db.setValues(data.lookupParameterRowMeta, lookupRow, data.prepStatementLookup);
      if (isDebug()) {
        logDebug(
            BaseMessages.getString(
                PKG,
                "Update.Log.ValuesSetForLookup",
                data.lookupParameterRowMeta.getString(lookupRow),
                rowMeta.getString(row)));
      }
      add = data.db.getLookup(data.prepStatementLookup);
      returnRowMeta = data.db.getReturnRowMeta();
    } else {
      add = null;
    }

    incrementLinesInput();

    if (add == null && lookup) {
      /*
       * nothing was found: throw error!
       */
      if (!meta.isErrorIgnored()) {
        if (getTransformMeta().isDoingErrorHandling()) {
          outputRow = null;
          // The message names this row's key; only the field names are the same for every row.
          data.stringErrorKeyNotFound =
              BaseMessages.getString(PKG, "Update.Exception.KeyCouldNotFound")
                  + data.lookupParameterRowMeta.getString(lookupRow);
          if (data.stringFieldnames == null) {
            data.stringFieldnames = "";
            for (int i = 0; i < data.lookupParameterRowMeta.size(); i++) {
              if (i > 0) {
                data.stringFieldnames += ", ";
              }
              data.stringFieldnames += data.lookupParameterRowMeta.getValueMeta(i).getName();
            }
          }
          // Sent to the error hop by processRow(), after the savepoint section of this row.
          data.keyNotFound = true;
        } else {
          throw new HopDatabaseException(
              BaseMessages.getString(PKG, "Update.Exception.KeyCouldNotFound")
                  + data.lookupParameterRowMeta.getString(lookupRow));
        }
      } else {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(PKG, "Update.Log.KeyCouldNotFound")
                  + data.lookupParameterRowMeta.getString(lookupRow));
        }
        if (!Utils.isEmpty(meta.getIgnoreFlagField())) { // set flag field!

          outputRow[rowMeta.size()] = Boolean.FALSE;
        }
      }
    } else {
      if (lookup && isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(PKG, "Update.Log.FoundRow")
                + data.lookupReturnRowMeta.getString(add));
      }

      /*
       * Row was found:
       *
       * UPDATE row or do nothing?
       */
      boolean update = false;

      if (!lookup) {
        // Update fields directly; with "compare in database" the UPDATE itself skips unchanged rows
        update = true;
      } else {
        for (int i = 0; i < data.valuenrs.length; i++) {
          IValueMeta valueMeta = rowMeta.getValueMeta(data.valuenrs[i]);
          Object rowValue = row[data.valuenrs[i]];
          IValueMeta returnValueMeta = returnRowMeta.getValueMeta(i);
          Object retValue = add[i];

          if (returnValueMeta.compare(retValue, valueMeta, rowValue) != 0) {
            update = true;
          }
        }
      }

      if (update) {
        // Create the update row...
        Object[] updateRow = new Object[data.updateParameterRowMeta.size()];
        for (int i = 0; i < data.valuenrs.length; i++) {
          updateRow[i] = row[data.valuenrs[i]]; // the setters
        }
        // add the where clause parameters, they are exactly the same for lookup and update
        for (int i = 0; i < lookupRow.length; i++) {
          updateRow[data.valuenrs.length + i] = lookupRow[i];
        }
        if (data.compareInDatabase) {
          addCompareParameters(rowMeta, row, updateRow, data.valuenrs.length + lookupRow.length);
        }

        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(PKG, "Update.Log.UpdateRow")
                  + data.lookupParameterRowMeta.getString(lookupRow));
        }
        if (data.recoveredBatches) {
          // Bound and run by the recovered batch: flushRecoveredBatch() passes the row on once the
          // database has committed or refused its update.
          addToRecoveredBatch(row, outputRow, updateRow);
          batched = true;
        } else {
          data.db.setValues(data.updateParameterRowMeta, updateRow, data.prepStatementUpdate);
          if (data.batchMode) {
            // Only added to the batch: flushBatch() runs it, then passes the row on to the output
            // or to the error hop, depending on what the database says about this row.
            data.db.insertRow(data.prepStatementUpdate, true, false);
            UpdateData.PendingRow pending =
                UpdateData.PendingRow.batched(row, outputRow, updateRow);
            data.batchBuffer.add(pending);
            data.pendingRows.add(pending);
            batched = true;
          } else {
            data.db.insertRow(data.prepStatementUpdate, false, !data.useSavepoints);
            incrementLinesUpdated();
          }
        }
      } else {
        incrementLinesSkipped();
      }

      if (!Utils.isEmpty(meta.getIgnoreFlagField())) { // add flag field!

        outputRow[rowMeta.size()] = Boolean.TRUE;
      }
    }

    return batched ? null : outputRow;
  }

  /**
   * True when every row is looked up first; false with "skip lookup" and with "compare in
   * database".
   */
  private boolean isLookingUp() {
    return !data.skipLookup && !data.compareInDatabase;
  }

  /**
   * Binds the "values differ" condition of the UPDATE: per update field the new value, then twice
   * whether it is set (1) or NULL (0). See {@link #appendCompareCondition}.
   */
  private void addCompareParameters(IRowMeta rowMeta, Object[] row, Object[] updateRow, int index)
      throws HopException {
    for (int valuenr : data.valuenrs) {
      Object value = row[valuenr];
      Long isSet = rowMeta.getValueMeta(valuenr).isNull(value) ? COMPARE_NULL : COMPARE_SET;
      updateRow[index++] = value;
      updateRow[index++] = isSet;
      updateRow[index++] = isSet;
    }
  }

  @Override
  public boolean processRow() throws HopException {

    boolean sendToErrorRow = false;
    String errorMessage = null;

    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...
      if (data.batchMode) {
        flushBatchOrStop();
      }
      if (data.recoveredBatches) {
        flushRecoveredBatchOrStop();
      }
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      Boolean fromVariable = meta.resolveSkipLookupVariable(this);
      data.skipLookup = fromVariable != null ? fromVariable : meta.isSkipLookup();

      if (fromVariable != null) {
        logBasic(
            BaseMessages.getString(
                PKG,
                "Update.Log.SkipLookupFromVariable",
                meta.getSkipLookupVariable(),
                Boolean.toString(fromVariable)));
      } else if (!Utils.isEmpty(meta.getSkipLookupVariable()) && isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG,
                "Update.Log.SkipLookupVariableNotDefined",
                meta.getSkipLookupVariable(),
                Boolean.toString(data.skipLookup)));
      }
      // What's the output Row format?
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
      DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      data.schemaTable =
          databaseMeta.getQuotedSchemaTableCombination(
              this, meta.getLookupField().getSchemaName(), meta.getLookupField().getTableName());

      // lookup the values!
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(PKG, "Update.Log.CheckingRow") + getInputRowMeta().getString(r));
      }

      ArrayList<Integer> keynrs = new ArrayList<>(meta.getLookupField().getLookupKeys().size());
      ArrayList<Integer> keynrs2 = new ArrayList<>(meta.getLookupField().getLookupKeys().size());

      for (int i = 0; i < meta.getLookupField().getLookupKeys().size(); i++) {
        UpdateKeyField keyItem = meta.getLookupField().getLookupKeys().get(i);
        int keynr = getInputRowMeta().indexOfValue(keyItem.getKeyStream());

        if (keynr < 0
            && // couldn't find field!
            !CONST_IS_NULL.equalsIgnoreCase(keyItem.getKeyCondition())
            && // No field needed!
            !CONST_IS_NOT_NULL.equalsIgnoreCase(keyItem.getKeyCondition()) // No field needed!
        ) {
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG, CONST_UPDATE_EXCEPTION_FIELD_REQUIRED, keyItem.getKeyStream()));
        }
        keynrs.add(keynr);

        // this operator needs two bindings
        if (CONST_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {
          keynrs.add(keynr);
          keynrs2.add(-1);
        }

        int keynr2 = getInputRowMeta().indexOfValue(keyItem.getKeyStream2());
        if (keynr2 < 0
            && // couldn't find field!
            CONST_BETWEEN.equalsIgnoreCase(keyItem.getKeyCondition()) // 2 fields needed!
        ) {
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG, CONST_UPDATE_EXCEPTION_FIELD_REQUIRED, keyItem.getKeyStream2()));
        }
        keynrs2.add(keynr2);

        if (isDebug()) {
          logDebug(
              BaseMessages.getString(PKG, "Update.Log.FieldHasDataNumbers", keyItem.getKeyStream())
                  + ""
                  + keynrs.get(keynrs.size() - 1));
        }
      }

      data.keynrs = ArrayUtils.toPrimitive(keynrs.toArray(new Integer[0]));
      data.keynrs2 = ArrayUtils.toPrimitive(keynrs2.toArray(new Integer[0]));

      // ICache the position of the compare fields in Row row
      //
      data.valuenrs = new int[meta.getLookupField().getUpdateFields().size()];
      for (int i = 0; i < meta.getLookupField().getUpdateFields().size(); i++) {
        UpdateField fieldItem = meta.getLookupField().getUpdateFields().get(i);
        data.valuenrs[i] = getInputRowMeta().indexOfValue(fieldItem.getUpdateStream());
        if (data.valuenrs[i] < 0) { // couldn't find field!

          throw new HopTransformException(
              BaseMessages.getString(
                  PKG, CONST_UPDATE_EXCEPTION_FIELD_REQUIRED, fieldItem.getUpdateStream()));
        }
        if (isDebug()) {
          logDebug(
              BaseMessages.getString(
                      PKG, "Update.Log.FieldHasDataNumbers", fieldItem.getUpdateStream())
                  + ""
                  + data.valuenrs[i]);
        }
      }
      if (!isLookingUp()) {
        // We skip lookup
        // but we need fields for update
        data.lookupParameterRowMeta = new RowMeta();
        for (int i = 0; i < meta.getLookupField().getLookupKeys().size(); i++) {
          UpdateKeyField keyItem = meta.getLookupField().getLookupKeys().get(i);
          if (CONST_BETWEEN.equalsIgnoreCase(keyItem.getKeyCondition())) {
            data.lookupParameterRowMeta.addValueMeta(
                getInputRowMeta().searchValueMeta(keyItem.getKeyStream()));
            data.lookupParameterRowMeta.addValueMeta(
                getInputRowMeta().searchValueMeta(keyItem.getKeyStream2()));
          } else {
            if (CONST_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {
              data.lookupParameterRowMeta.addValueMeta(
                  getInputRowMeta().searchValueMeta(keyItem.getKeyStream()));
              data.lookupParameterRowMeta.addValueMeta(
                  getInputRowMeta().searchValueMeta(keyItem.getKeyStream()).clone());
            } else if (!CONST_IS_NULL.equalsIgnoreCase(keyItem.getKeyCondition())
                && !CONST_IS_NOT_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {
              data.lookupParameterRowMeta.addValueMeta(
                  getInputRowMeta().searchValueMeta(keyItem.getKeyStream()));
            }
          }
        }
      } else {
        setLookup(getInputRowMeta());
      }
      if (data.compareInDatabase) {
        verifyComparable();
      }
      prepareUpdate(getInputRowMeta());
      if (data.recoveredBatches) {
        createRecoveredBatch();
      }
    }

    try {
      data.keyNotFound = false;
      IRowMeta inputRowMeta = getInputRowMeta();
      Object[] outputRow =
          data.useSavepoints
              ? data.db.runInSavepoint(() -> lookupValues(inputRowMeta, r))
              : lookupValues(inputRowMeta, r); // add new values to the row in rowset[0].
      if (data.useSavepoints) {
        commitEveryCommitSize();
      }
      if (data.keyNotFound) {
        putErrorInOrder(r, data.stringErrorKeyNotFound, data.stringFieldnames, CONST_UPD001);
      }
      if (outputRow != null) {
        putRowInOrder(outputRow); // copy non-ignored rows to output rowset(s)
      }
      if (checkFeedback(getLinesRead()) && isBasic()) {
        logBasic(BaseMessages.getString(PKG, "Update.Log.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      if (getTransformMeta().isDoingErrorHandling()) {
        sendToErrorRow = true;
        errorMessage = e.toString();
        if (data.recoveredBatches) {
          // Between two batches the transaction holds no updates, only lookups, so rolling it back
          // loses nothing. Where a failed statement aborts the transaction (PostgreSQL, DuckDB)
          // the lookups of the next rows can run again.
          data.db.rollback();
          prepareLookupAgainIfClosed();
        }
      } else {
        logError(BaseMessages.getString(PKG, "Update.Log.ErrorInTransform"), e);
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }

      if (sendToErrorRow) {
        // Simply add this row to the error row
        putErrorInOrder(r, errorMessage, null, CONST_UPD001);
      }
    }

    // Outside the try above: a failed batch is about the rows in it, not about this row.
    // The rows waiting behind the batch count as well, so that memory stays at one commit size
    // when few rows need an update: the batch then runs before it is full.
    if (data.batchMode && data.pendingRows.size() >= data.commitSize && !flushBatchOrStop()) {
      setOutputDone();
      return false;
    }
    if (data.recoveredBatches
        && data.pendingRows.size() >= data.commitSize
        && !flushRecoveredBatchOrStop()) {
      setOutputDone();
      return false;
    }

    return true;
  }

  /**
   * Passes a row on to the output, after the rows of a pending batch that came in before it.
   *
   * @param outputRow the row for the output
   */
  private void putRowInOrder(Object[] outputRow) throws HopTransformException {
    if (data.batchBuffer.isEmpty()) {
      putRow(data.outputRowMeta, outputRow);
    } else {
      data.pendingRows.add(UpdateData.PendingRow.output(outputRow));
    }
  }

  /**
   * Passes a row on to the error hop, after the rows of a pending batch that came in before it.
   *
   * @param inputRow the row as it came in
   */
  private void putErrorInOrder(
      Object[] inputRow, String errorMessage, String errorFields, String errorCode)
      throws HopTransformException {
    if (data.batchBuffer.isEmpty()) {
      putError(getInputRowMeta(), inputRow, 1L, errorMessage, errorFields, errorCode);
    } else {
      data.pendingRows.add(
          UpdateData.PendingRow.error(inputRow, errorMessage, errorFields, errorCode));
    }
  }

  /**
   * Passes every pending row on in the order the rows came in: a failed row to the error hop, the
   * others to the output. Empties the batch.
   */
  private void releasePendingRows() throws HopTransformException {
    for (UpdateData.PendingRow row : data.pendingRows) {
      if (row.isFailed()) {
        putError(
            getInputRowMeta(),
            row.getInputRow(),
            1L,
            row.getErrorMessage(),
            row.getErrorFields(),
            row.getErrorCode());
      } else {
        putRow(data.outputRowMeta, row.getOutputRow());
        if (row.isBatched() && !row.isWrittenInStatement()) {
          if (data.compareInDatabase && row.getUpdateCount() == 0) {
            // With "compare in database" an update count of 0 is an unchanged row or a missing key.
            incrementLinesSkipped();
          } else {
            incrementLinesUpdated();
          }
        }
      }
    }
    // The rows of statements of several rows, counted from the update count of each statement.
    for (int i = 0; i < data.statementRowsUpdated; i++) {
      incrementLinesUpdated();
    }
    for (int i = 0; i < data.statementRowsSkipped; i++) {
      incrementLinesSkipped();
    }
    clearPendingRows();
  }

  private void clearPendingRows() {
    data.pendingRows.clear();
    data.batchBuffer.clear();
    data.statementRowsUpdated = 0;
    data.statementRowsSkipped = 0;
  }

  /**
   * Runs the batch, stopping the transform when that fails without an error hop.
   *
   * @return false when the transform was stopped
   */
  private boolean flushBatchOrStop() {
    try {
      flushBatch();
      return true;
    } catch (HopException e) {
      logError(BaseMessages.getString(PKG, "Update.Log.ErrorInTransform"), e);
      setErrors(1);
      stopAll();
      return false;
    }
  }

  /**
   * Runs and commits the JDBC batch, then passes every pending row on in the order the rows came
   * in: a row of the batch goes to the output when the database updated it and to the error hop
   * when it didn't; the rows that waited between them go where they were already headed.
   *
   * <p>Before, a row went to the output as soon as it was added to the batch, and a failed batch
   * only surfaced on the row that happened to run it, at the commit size. So the error hop got that
   * row (100, 200, ...) instead of the one that failed (97, 194, ...), which had already gone to
   * the output.
   *
   * @throws HopException when the batch fails without an error hop: the transaction is rolled back
   */
  @VisibleForTesting
  void flushBatch() throws HopException {
    if (data.batchBuffer.isEmpty()) {
      return;
    }
    PreparedStatement statement = data.prepStatementUpdate;
    try {
      statement.executeBatch();
      data.db.commit();
      statement.clearBatch();
    } catch (SQLException e) {
      HopDatabaseBatchException be =
          Database.createHopDatabaseBatchException(
              BaseMessages.getString(PKG, "Update.Exception.BatchFailed", data.schemaTable), e);
      data.db.clearBatch(statement);
      if (!getTransformMeta().isDoingErrorHandling()) {
        data.db.rollback();
        clearPendingRows();
        throw be;
      }
      // Keep what the database did apply, then sort out the rows.
      data.db.commit(true);
      routeFailedBatch(be.toString(), be.getUpdateCounts(), be.getExceptionsList());
      return;
    }
    releasePendingRows();
  }

  /**
   * Works out which rows of a failed batch the database refused, whatever shape the update counts
   * of the driver have, then passes every pending row on to exactly one stream, in the order the
   * rows came in.
   *
   * <ul>
   *   <li>One count per row, with {@link Statement#EXECUTE_FAILED} at the rows that failed: SQL
   *       Server, MySQL, H2.
   *   <li>Fewer counts than rows: the driver stopped at the first failure. The row at {@code
   *       counts.length} failed and the rows after it were never sent, so they are sent again as a
   *       new batch, which can fail in its turn: Oracle, Derby. A failure on the first row gives a
   *       zero-length array.
   *   <li>No counts: nothing says which rows were applied, and sending them again could update a
   *       row twice, so they all go to the error hop.
   * </ul>
   *
   * @throws HopException when there are more counts than rows: they can't belong to this batch
   */
  @VisibleForTesting
  void routeFailedBatch(String errorMessage, int[] updateCounts, List<Exception> exceptionsList)
      throws HopException {
    List<UpdateData.PendingRow> buffer = data.batchBuffer;
    int size = buffer.size();
    if (updateCounts != null && updateCounts.length > size) {
      clearPendingRows();
      throw new HopException(
          BaseMessages.getString(
              PKG, "Update.Exception.BatchCountsMismatch", updateCounts.length, size));
    }

    int from = 0;
    int[] counts = updateCounts;
    String message = errorMessage;
    List<Exception> exceptions = exceptionsList == null ? List.of() : exceptionsList;

    while (from < size) {
      int counted = counts == null ? 0 : counts.length;
      int exceptionNr = 0;
      for (int i = 0; i < counted; i++) {
        // SUCCESS_NO_INFO and a count of zero (no row matched the key) are not failures.
        if (counts[i] == Statement.EXECUTE_FAILED) {
          String rowMessage = message;
          if (exceptionNr < exceptions.size()) {
            rowMessage = exceptions.get(exceptionNr++).toString();
          }
          buffer.get(from + i).fail(rowMessage, null, CONST_UPD002);
        }
      }
      from += counted;
      if (from >= size) {
        break;
      }

      if (counts == null) {
        for (int i = from; i < size; i++) {
          buffer.get(i).fail(message, null, CONST_UPD002);
        }
        break;
      }

      // The driver stopped here: this is the row it refused.
      buffer.get(from).fail(message, null, CONST_UPD002);
      from++;
      if (from >= size) {
        break;
      }

      // The rows after it were never sent.
      try {
        counts = retryBatch(from, size);
        message = errorMessage;
        exceptions = List.of();
      } catch (HopDatabaseBatchException be) {
        counts = be.getUpdateCounts();
        message = be.toString();
        exceptions = be.getExceptionsList() == null ? List.of() : be.getExceptionsList();
      }
    }
    releasePendingRows();
  }

  /**
   * Sends rows {@code [from, to)} of the batch again as one batch, and commits them.
   *
   * @return the update counts, relative to {@code from}
   */
  private int[] retryBatch(int from, int to) throws HopException {
    PreparedStatement statement = data.prepStatementUpdate;
    try {
      for (int i = from; i < to; i++) {
        data.db.setValues(
            data.updateParameterRowMeta, data.batchBuffer.get(i).getBindValues(), statement);
        statement.addBatch();
      }
      int[] counts = statement.executeBatch();
      data.db.commit();
      statement.clearBatch();
      return counts;
    } catch (SQLException e) {
      data.db.clearBatch(statement);
      data.db.commit(true);
      throw Database.createHopDatabaseBatchException(
          BaseMessages.getString(PKG, "Update.Exception.BatchFailed", data.schemaTable), e);
    }
  }

  /**
   * Creates the recovered batch: one of several rows per UPDATE when that is asked for and possible
   * (see {@link #multiRowBatch()}), otherwise one on the UPDATE statement of one row. Some drivers
   * (DuckDB) close the statement when a batch fails; the batch then prepares it again.
   */
  private void createRecoveredBatch() throws HopDatabaseException {
    MultiRowBatch multiRow = multiRowBatch();
    if (multiRow != null) {
      data.batch = multiRow;
      return;
    }
    String sql = data.updateSql;
    data.batch =
        RecoverableBatch.of(
                data.db,
                data.prepStatementUpdate,
                (statement, bindRow) ->
                    data.db.setValues(data.updateParameterRowMeta, bindRow, statement),
                data.batchSupport)
            .withStatementFactory(
                () -> {
                  PreparedStatement again = data.db.getConnection().prepareStatement(sql);
                  data.prepStatementUpdate = again;
                  return again;
                });
  }

  /**
   * Adds the update of a row to the recovered batch. The row waits in {@link
   * UpdateData#batchBuffer} until the batch has run.
   */
  private void addToRecoveredBatch(Object[] row, Object[] outputRow, Object[] updateRow)
      throws HopDatabaseException {
    if (data.batch instanceof MultiRowBatch) {
      // A multi-row batch binds its rows when it runs. Binding the row to the one-row statement
      // now, without running it, finds a value that can't be bound when the row arrives, with the
      // same error, as the one-row batch does.
      data.db.setValues(data.updateParameterRowMeta, updateRow, data.prepStatementUpdate);
    }
    data.batch.add(updateRow, outputRow);
    UpdateData.PendingRow pending = UpdateData.PendingRow.batched(row, outputRow, updateRow);
    data.batchBuffer.add(pending);
    data.pendingRows.add(pending);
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
      logError(BaseMessages.getString(PKG, "Update.Log.ErrorInTransform"), e);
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
   * pending rows is passed on, and the failure is thrown, as with any batch.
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
          BaseMessages.getString(PKG, "Update.Exception.BatchFailed", data.schemaTable), e);
    } catch (HopException e) {
      clearPendingRows();
      throw e;
    } finally {
      if (data.batch instanceof RecoverableBatch rowBatch) {
        data.prepStatementUpdate = rowBatch.getStatement();
      }
    }
    if (data.batch instanceof MultiRowBatch multiRow
        && multiRow.isStatementCountsUnknown()
        && !data.statementCountsFallbackLogged) {
      data.statementCountsFallbackLogged = true;
      logBasic(BaseMessages.getString(PKG, "Update.Log.CompareStatementCountsUnknown"));
    }
    releasePendingRows();
  }

  /**
   * Settles the rows of {@link UpdateData#batchBuffer}: the batch gives every row its verdict once,
   * in the order the rows were added. {@link #releasePendingRows()} passes them on afterwards.
   */
  private IBatchRowListener recoveredBatchListener() {
    return new IBatchRowListener() {
      @Override
      public void rowWritten(Object[] outputRow) {
        rowWritten(outputRow, Statement.SUCCESS_NO_INFO);
      }

      @Override
      public void rowWritten(Object[] outputRow, int updateCount) {
        data.batchBuffer.get(data.settledRows++).written(updateCount);
      }

      @Override
      public void rowsWritten(List<Object[]> outputRows, int updateCount) {
        // The rows of one statement of several rows, with the records it changed in all. With
        // "compare in database" on a unique key that is the number of its rows that changed
        // something; the batch never gives a count outside 0..rows then (withStatementCounts).
        int rows = outputRows.size();
        boolean counted = data.compareInDatabase && updateCount >= 0 && updateCount <= rows;
        for (int i = 0; i < rows; i++) {
          UpdateData.PendingRow pending = data.batchBuffer.get(data.settledRows++);
          if (counted) {
            pending.writtenInStatement();
          } else {
            pending.written(Statement.SUCCESS_NO_INFO);
          }
        }
        if (counted) {
          data.statementRowsUpdated += updateCount;
          data.statementRowsSkipped += rows - updateCount;
        }
      }

      @Override
      public void rowRejected(Object[] outputRow, String message, boolean attempted) {
        data.batchBuffer
            .get(data.settledRows++)
            .fail(message, null, attempted ? CONST_UPD002 : CONST_UPD003);
      }

      @Override
      public void rowNotBound(Object[] outputRow, HopDatabaseException error) {
        // A value that can't be bound, found by a multi-row batch when it runs. Update binds every
        // row when it arrives (addToRecoveredBatch), so this is not expected; the row gets the
        // verdict it would have had then, see processRow().
        data.batchBuffer.get(data.settledRows++).fail(error.toString(), null, CONST_UPD001);
      }
    };
  }

  /**
   * At the end of a single-threaded iteration, and when the transform is disposed: runs what waits
   * in the recovered batch, or drops it when the transform failed or was stopped, so that no row is
   * committed that is not passed on.
   */
  private void flushOrDiscardRecoveredBatch() throws HopException {
    if (data.batch == null) {
      return;
    }
    if (getErrors() > 0 || isStopped()) {
      int dropped = data.batch.discard().size();
      clearPendingRows();
      if (dropped > 0) {
        logError(BaseMessages.getString(PKG, "Update.Log.BatchDiscarded", String.valueOf(dropped)));
      }
      return;
    }
    flushRecoveredBatch();
  }

  /**
   * Some drivers (DuckDB) close a prepared statement when it fails. After a row failed, the lookup
   * statement is prepared again if the driver closed it, so that the next rows can still be looked
   * up instead of all failing on the closed statement. A driver that keeps the statement open keeps
   * it as it is.
   */
  private void prepareLookupAgainIfClosed() throws HopDatabaseException {
    if (data.prepStatementLookup == null || !isClosed(data.prepStatementLookup)) {
      return;
    }
    try {
      data.prepStatementLookup = data.db.getConnection().prepareStatement(data.lookupSql);
    } catch (SQLException e) {
      throw new HopDatabaseException(
          "Unable to prepare statement for SQL statement [" + data.lookupSql + "]", e);
    }
  }

  /**
   * @return true if the driver says it closed the statement; a driver that can't say is taken to
   *     keep it open, as before
   */
  private static boolean isClosed(Statement statement) {
    try {
      return statement.isClosed();
    } catch (SQLException e) {
      return false;
    }
  }

  /**
   * The lookup keys drive the WHERE clause of both the lookup SELECT and the UPDATE. Without a
   * single key we would generate a statement ending in a dangling WHERE, so fail with a
   * configuration error instead of letting the database report invalid SQL.
   */
  private void verifyLookupKeys() throws HopTransformException {
    if (meta.getLookupField().getLookupKeys().isEmpty()) {
      throw new HopTransformException(BaseMessages.getString(PKG, "Update.Exception.NoKeyFields"));
    }
  }

  public void setLookup(IRowMeta rowMeta) throws HopException {
    verifyLookupKeys();

    data.lookupParameterRowMeta = new RowMeta();
    data.lookupReturnRowMeta = new RowMeta();

    DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);

    StringBuilder sql = new StringBuilder();

    sql.append("SELECT ");

    for (int i = 0; i < meta.getLookupField().getUpdateFields().size(); i++) {
      UpdateField fieldItem = meta.getLookupField().getUpdateFields().get(i);

      if (i != 0) {
        sql.append(", ");
      }
      sql.append(databaseMeta.quoteField(fieldItem.getUpdateLookup()));
      data.lookupReturnRowMeta.addValueMeta(rowMeta.searchValueMeta(fieldItem.getUpdateStream()));
    }

    sql.append(" FROM " + data.schemaTable + " WHERE ");

    for (int i = 0; i < meta.getLookupField().getLookupKeys().size(); i++) {
      UpdateKeyField keyItem = meta.getLookupField().getLookupKeys().get(i);
      if (i != 0) {
        sql.append(" AND ");
      }

      sql.append(" ( ( ");

      sql.append(databaseMeta.quoteField(keyItem.getKeyLookup()));
      if (CONST_BETWEEN.equalsIgnoreCase(keyItem.getKeyCondition())) {
        sql.append(" BETWEEN ? AND ? ");
        data.lookupParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
        data.lookupParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream2()));
      } else {
        if (CONST_IS_NULL.equalsIgnoreCase(keyItem.getKeyCondition())
            || CONST_IS_NOT_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {
          sql.append(" ").append(keyItem.getKeyCondition()).append(" ");
        } else if (CONST_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {

          sql.append(" IS NULL AND ");

          if (databaseMeta.requiresCastToVariousForIsNull()) {
            sql.append("CAST(? AS VARCHAR(256)) IS NULL");
          } else {
            sql.append("? IS NULL");
          }
          // null check
          data.lookupParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
          sql.append(" ) OR ( ")
              .append(databaseMeta.quoteField(keyItem.getKeyLookup()))
              .append(" = ?");
          // equality check, cloning so auto-rename because of adding same fieldname does not cause
          // problems
          data.lookupParameterRowMeta.addValueMeta(
              rowMeta.searchValueMeta(keyItem.getKeyStream()).clone());

        } else {
          sql.append(" ").append(keyItem.getKeyCondition()).append(" ? ");
          data.lookupParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
        }
      }
      sql.append(" ) ) ");
    }

    try {
      if (isDetailed()) {
        logDetailed("Setting preparedStatement to [" + sql + "]");
      }
      data.lookupSql = databaseMeta.stripCR(sql);
      data.prepStatementLookup = data.db.getConnection().prepareStatement(data.lookupSql);
    } catch (SQLException ex) {
      throw new HopDatabaseException(
          "Unable to prepare statement for SQL statement [" + sql + "]", ex);
    }
  }

  // Lookup certain fields in a table
  public void prepareUpdate(IRowMeta rowMeta) throws HopException {
    verifyLookupKeys();

    DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
    data.updateParameterRowMeta = new RowMeta();

    StringBuilder sql = new StringBuilder();

    sql.append("UPDATE ").append(data.schemaTable).append(Const.CR);
    sql.append("SET ");

    for (int i = 0; i < meta.getLookupField().getUpdateFields().size(); i++) {

      UpdateField fieldItem = meta.getLookupField().getUpdateFields().get(i);

      if (i != 0) {
        sql.append(",   ");
      }
      sql.append(databaseMeta.quoteField(fieldItem.getUpdateLookup()));
      sql.append(" = ?").append(Const.CR);
      data.updateParameterRowMeta.addValueMeta(
          rowMeta.searchValueMeta(fieldItem.getUpdateStream()));
    }

    sql.append("WHERE ");

    for (int i = 0; i < meta.getLookupField().getLookupKeys().size(); i++) {

      UpdateKeyField keyItem = meta.getLookupField().getLookupKeys().get(i);

      if (i != 0) {
        sql.append("AND   ");
      }
      sql.append(" ( ( ");
      sql.append(databaseMeta.quoteField(keyItem.getKeyLookup()));
      if (CONST_BETWEEN.equalsIgnoreCase(keyItem.getKeyCondition())) {
        sql.append(" BETWEEN ? AND ? ");
        data.updateParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
        data.updateParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream2()));
      } else if (CONST_IS_NULL.equalsIgnoreCase(keyItem.getKeyCondition())
          || CONST_IS_NOT_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {
        sql.append(" ").append(keyItem.getKeyCondition()).append(" ");
      } else if (CONST_NULL.equalsIgnoreCase(keyItem.getKeyCondition())) {

        sql.append(" IS NULL AND ");

        if (databaseMeta.requiresCastToVariousForIsNull()) {
          sql.append("CAST(? AS VARCHAR(256)) IS NULL");
        } else {
          sql.append("? IS NULL");
        }
        // null check
        data.updateParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
        sql.append(" ) OR ( ")
            .append(databaseMeta.quoteField(keyItem.getKeyLookup()))
            .append(" = ?");
        // equality check, cloning so auto-rename because of adding same fieldname does not cause
        // problems
        data.updateParameterRowMeta.addValueMeta(
            rowMeta.searchValueMeta(keyItem.getKeyStream()).clone());

      } else {
        sql.append(" ").append(keyItem.getKeyCondition()).append(" ? ");
        data.updateParameterRowMeta.addValueMeta(rowMeta.searchValueMeta(keyItem.getKeyStream()));
      }
      sql.append(" ) ) ");
    }
    if (data.compareInDatabase) {
      appendCompareCondition(databaseMeta, rowMeta, sql);
    }
    try {
      if (isDetailed()) {
        logDetailed("Setting update preparedStatement to [" + sql + "]");
      }
      data.updateSql = databaseMeta.stripCR(sql);
      data.prepStatementUpdate = data.db.getConnection().prepareStatement(data.updateSql);
    } catch (SQLException ex) {
      throw new HopDatabaseException(
          "Unable to prepare statement for SQL statement [" + sql + "]", ex);
    }
  }

  /**
   * Adds the "values differ" condition to the WHERE clause of the UPDATE, so a row whose update
   * fields already hold the new values is left alone. Per field it is the NULL-safe "is distinct
   * from" in standard SQL:
   *
   * <pre>( col &lt;&gt; ? OR ( col IS NULL AND ? = 1 ) OR ( col IS NOT NULL AND ? = 0 ) )</pre>
   *
   * The first parameter is the new value, the other two say whether it is set (1) or NULL (0). A
   * number is used instead of {@code ? IS NULL} because several databases (DB2, Derby, PostgreSQL
   * in some setups) can't type a parameter that is only tested for NULL.
   */
  private void appendCompareCondition(
      DatabaseMeta databaseMeta, IRowMeta rowMeta, StringBuilder sql) throws HopTransformException {
    sql.append("AND   ( ");
    for (int i = 0; i < meta.getLookupField().getUpdateFields().size(); i++) {
      UpdateField fieldItem = meta.getLookupField().getUpdateFields().get(i);
      String column = databaseMeta.quoteField(fieldItem.getUpdateLookup());
      if (i != 0) {
        sql.append(Const.CR).append("   OR ");
      }
      sql.append("( ")
          .append(column)
          .append(" <> ? OR ( ")
          .append(column)
          .append(" IS NULL AND ? = 1 ) OR ( ")
          .append(column)
          .append(" IS NOT NULL AND ? = 0 ) )");

      IValueMeta valueMeta = rowMeta.searchValueMeta(fieldItem.getUpdateStream());
      if (valueMeta == null) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, CONST_UPDATE_EXCEPTION_FIELD_REQUIRED, fieldItem.getUpdateStream()));
      }
      // Clones, so adding the same field again doesn't rename the input row's own value meta.
      data.updateParameterRowMeta.addValueMeta(valueMeta.clone());
      data.updateParameterRowMeta.addValueMeta(new ValueMetaInteger(valueMeta.getName() + "_set"));
      data.updateParameterRowMeta.addValueMeta(new ValueMetaInteger(valueMeta.getName() + "_set"));
    }
    sql.append(" ) ");
  }

  /**
   * "Compare in database" compares every update field with {@code <>} in the database: a column the
   * database can't compare that way (a LOB, XML, ...; see {@link
   * org.apache.hop.core.database.IDatabase#isDmlComparable}) can't be an update field. When the
   * columns can't be read, the UPDATE itself says what is wrong.
   */
  private void verifyComparable() throws HopException {
    List<String> columns = new ArrayList<>();
    for (UpdateField field : meta.getLookupField().getUpdateFields()) {
      columns.add(field.getUpdateLookup());
    }
    List<DmlColumn> found;
    try {
      found =
          DmlColumns.fromTable(
              data.db,
              resolve(meta.getLookupField().getSchemaName()),
              resolve(meta.getLookupField().getTableName()),
              columns);
    } catch (HopDatabaseException e) {
      if (isDetailed()) {
        logDetailed(e.getMessage());
      }
      return;
    }
    for (DmlColumn column : found) {
      if (!column.comparable()) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "Update.Exception.CompareInDatabaseNotComparable",
                column.column(),
                Const.NVL(column.nativeType(), "")));
      }
    }
  }

  /**
   * A batch that updates several rows per statement, when that is asked for and possible: every key
   * condition is "=" on a column of its own, no update field writes a key column or a column twice,
   * and the database declares an UPDATE of several rows (see {@link DmlSupport#planStatements}).
   * With a lookup Update needs no update count per row: the lookup has already told which rows need
   * an UPDATE, and with "skip lookup" every row counts as updated. With "compare in database" the
   * statements only update the rows that differ, and the update count of each statement counts its
   * rows as updated or skipped: that needs key columns that are the primary key or a unique index
   * ({@link #notUniqueReason}). On another key, a database whose UPDATE of several rows returns its
   * rows ({@link DmlSyntax#updateReturnsSource()}, PostgreSQL) has each statement return the rows
   * that changed a record, see {@link MultiRowBatch#withChangedRows()}; on the others every row
   * gets a statement of its own. Only used with {@link UpdateData#recoveredBatches}.
   *
   * @return the batch, or null to update one row per statement
   */
  private MultiRowBatch multiRowBatch() throws HopDatabaseException {
    // A flush never holds more than a commit's worth of rows.
    int asked = Math.min(meta.getRowsPerStatement(this), data.commitSize);
    if (asked <= 1) {
      return null;
    }
    List<UpdateKeyField> keyFields = meta.getLookupField().getLookupKeys();
    Set<String> names = new HashSet<>();
    List<String> keyColumns = new ArrayList<>();
    for (int i = 0; i < keyFields.size(); i++) {
      UpdateKeyField keyField = keyFields.get(i);
      String condition = Const.NVL(keyField.getKeyCondition(), "").trim();
      String column = keyField.getKeyLookup();
      if (!"=".equals(condition)
          || keyFields.size() != data.keynrs.length
          || data.keynrs[i] < 0
          || data.keynrs2[i] >= 0
          || Utils.isEmpty(column)
          || !names.add(column.toUpperCase(Locale.ROOT))) {
        logOneRowPerStatement(
            asked,
            BaseMessages.getString(
                PKG,
                "Update.Log.OneRowPerStatement.Condition",
                Const.NVL(column, ""),
                Const.NVL(keyField.getKeyCondition(), "")));
        return null;
      }
      keyColumns.add(column);
    }
    List<String> setColumns = new ArrayList<>();
    for (UpdateField updateField : meta.getLookupField().getUpdateFields()) {
      String column = updateField.getUpdateLookup();
      if (Utils.isEmpty(column) || !names.add(column.toUpperCase(Locale.ROOT))) {
        logOneRowPerStatement(
            asked,
            BaseMessages.getString(
                PKG, "Update.Log.OneRowPerStatement.Column", Const.NVL(column, "")));
        return null;
      }
      setColumns.add(column);
    }

    DatabaseMeta databaseMeta = data.db.getDatabaseMeta();
    String schema = resolve(meta.getLookupField().getSchemaName());
    String table = resolve(meta.getLookupField().getTableName());
    DmlSpec spec;
    DmlPlan plan;
    try {
      DmlSyntax syntax = databaseMeta.getIDatabase().getDmlSyntax();
      List<DmlColumn> keys;
      List<DmlColumn> set;
      if (syntax != null && syntax.castParameters()) {
        // The parameters of the derived table are cast to the column types (SQL Server).
        keys = DmlColumns.fromTable(data.db, schema, table, keyColumns);
        set = DmlColumns.fromTable(data.db, schema, table, setColumns);
      } else {
        keys = keyColumns.stream().map(DmlColumn::of).toList();
        set = setColumns.stream().map(DmlColumn::of).toList();
      }
      // With "compare in database" the statements only update the rows that differ.
      spec = DmlSpec.update(data.schemaTable, keys, set, data.compareInDatabase);
      plan =
          DmlSupport.planStatements(
              databaseMeta,
              data.db.getDatabaseMetaData(),
              spec,
              schema,
              table,
              new DmlSupport.Options(null, asked, false),
              this);
    } catch (HopDatabaseException e) {
      // The UPDATE of one row needs none of this, so it still runs.
      logOneRowPerStatement(asked, e.getMessage());
      return null;
    }
    if (!plan.isSupported() || plan.getRowsPerStatement() <= 1) {
      logOneRowPerStatement(
          asked, plan.isSupported() ? Const.NVL(plan.getNote(), "") : plan.getUnsupportedReason());
      return null;
    }
    // On a key that is not unique, a database whose UPDATE of several rows returns the rows that
    // changed a record says it of each row; elsewhere every row gets a statement of its own.
    boolean returning = false;
    if (data.compareInDatabase) {
      String notUnique = notUniqueReason(schema, table, keyColumns);
      if (notUnique != null) {
        DmlSyntax syntax = plan.getSyntax();
        if (syntax == null
            || !syntax.updateReturnsSource()
            || syntax.updateForm() != DmlSyntax.UpdateForm.FROM_SOURCE
            || syntax.rowSource() != DmlSyntax.RowSource.VALUES) {
          logOneRowPerStatement(asked, notUnique);
          return null;
        }
        returning = true;
        spec = spec.withRowNumbersReturned();
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG, "Update.Log.CompareReturningRows", String.join(", ", keyColumns)));
        }
      }
    }

    // The bind row of the statements holds the key values, then the new values: see
    // multiRowBindRow().
    IRowMeta bindRowMeta = new RowMeta();
    int values = data.valuenrs.length;
    for (int i = 0; i < keyColumns.size(); i++) {
      bindRowMeta.addValueMeta(data.updateParameterRowMeta.getValueMeta(values + i));
    }
    for (int i = 0; i < values; i++) {
      bindRowMeta.addValueMeta(data.updateParameterRowMeta.getValueMeta(i));
    }
    DmlStatements statements = DmlStatements.of(data.db, plan, spec, bindRowMeta);
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG,
              "Update.Log.RowsPerStatement",
              Integer.toString(plan.getRowsPerStatement()),
              statements.statement(plan.getRowsPerStatement()).getSql()));
      if (plan.getNote() != null) {
        logDetailed(plan.getNote());
      }
    }
    MultiRowBatch batch =
        statements.newBatch(data.db, data.batchSupport).withBindRowMapping(this::multiRowBindRow);
    if (returning) {
      // Every row is reported with 1 when it changed a record, 0 otherwise.
      return batch.withChangedRows();
    }
    // "Compare in database" counts a row as updated or skipped from the update count of its
    // statement: one that can't be the total of its rows makes the batch fall back to one row per
    // statement, see releasePendingRows().
    return data.compareInDatabase ? batch.withStatementCounts() : batch;
  }

  /**
   * "Compare in database" counts the rows of a statement of several rows from its update count: the
   * records it changed. That is the number of input rows that changed something only when each row
   * matches one record at most, so when the key columns are the primary key or a unique index.
   *
   * @return why the key is not known to be unique, or null when it is
   */
  private String notUniqueReason(String schema, String table, List<String> keyColumns) {
    DmlSupport.UniqueKey uniqueKey;
    try {
      uniqueKey = DmlSupport.uniqueKey(data.db.getDatabaseMetaData(), schema, table, keyColumns);
    } catch (SQLException | HopDatabaseException e) {
      return BaseMessages.getString(
          PKG,
          "Update.Log.OneRowPerStatement.CompareUniqueKeyUnknown",
          String.join(", ", keyColumns),
          e.getMessage());
    }
    if (uniqueKey == DmlSupport.UniqueKey.ONLY_THE_KEY
        || uniqueKey == DmlSupport.UniqueKey.THE_KEY_AND_OTHERS) {
      return null;
    }
    return BaseMessages.getString(
        PKG, "Update.Log.OneRowPerStatement.CompareNotUnique", String.join(", ", keyColumns));
  }

  /**
   * The bind row of a multi-row UPDATE: the key values, then the new values. The parameters of the
   * UPDATE of one row are the other way around: the new values, then the key values, then with
   * "compare in database" the parameters of its condition, which the multi-row UPDATE compares with
   * the new values themselves.
   */
  private Object[] multiRowBindRow(Object[] updateRow) {
    int values = data.valuenrs.length;
    int compare = data.compareInDatabase ? 3 * values : 0;
    int keys = updateRow.length - values - compare;
    Object[] bindRow = new Object[keys + values];
    System.arraycopy(updateRow, values, bindRow, 0, keys);
    System.arraycopy(updateRow, 0, bindRow, keys, values);
    return bindRow;
  }

  private void logOneRowPerStatement(int asked, String reason) {
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "Update.Log.OneRowPerStatement", Integer.toString(asked), reason));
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
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.update.skip_lookup",
                meta.isSkipLookup(),
                "hop.update.compare_in_database_requested",
                meta.isCompareInDatabase(),
                "hop.update.batch_requested",
                meta.isUseBatchUpdate(),
                "hop.update.lookup_key_count",
                (long)
                    (meta.getLookupField() == null || meta.getLookupField().getLookupKeys() == null
                        ? 0
                        : meta.getLookupField().getLookupKeys().size()),
                "hop.update.configured_update_field_count",
                (long)
                    (meta.getLookupField() == null
                            || meta.getLookupField().getUpdateFields() == null
                        ? 0
                        : meta.getLookupField().getUpdateFields().size())));

    if (super.init()) {

      if (Utils.isEmpty(meta.getConnection())) {
        logError(BaseMessages.getString(PKG, "Update.Init.ConnectionMissing", getTransformName()));
        return false;
      }
      String conflict = meta.getCompareInDatabaseConflict(this);

      if (conflict != null) {
        logError(BaseMessages.getString(PKG, conflict));
        return false;
      }

      DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      data.db = new Database(this, this, databaseMeta);

      try {
        data.db.connect();

        if (isDetailed()) {
          logDetailed(BaseMessages.getString(PKG, "Update.Log.ConnectedToDB"));
        }

        data.commitSize = meta.getCommitSize(this);
        data.db.setCommit(data.commitSize);

        // How a failed batch is handled on this connection. Only a contract validated against the
        // database (or chosen on the connection) recovers batches with RecoverableBatch; every
        // other connection keeps the handling below, exactly as it always was.
        data.batchSupport = BatchSupport.of(databaseMeta.getIDatabase(), this);
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(PKG, "Update.Log.BatchSupport", data.batchSupport.describe()));
        }
        data.recoveredBatches =
            data.batchSupport.isRecovered()
                && meta.isUseBatchUpdate()
                && data.commitSize > 0
                && !data.db.isAutoCommit()
                && data.db.getUseBatchInsert(true);

        // "Compare in database" needs the update count of every row, which only a recovered batch
        // reports for sure; elsewhere the rows are handled as without the option.
        data.compareInDatabase = data.recoveredBatches && meta.isCompareInDatabase();
        if (meta.isCompareInDatabase() && !data.compareInDatabase) {
          logBasic(BaseMessages.getString(PKG, "Update.Log.CompareInDatabaseNotUsed"));
        }

        if (data.recoveredBatches) {
          // Batching stays on with an error hop, without a savepoint per row: the contract tells
          // which rows of a failed batch were refused.
          data.useSavepoints = false;
          data.batchMode = false;
        } else {
          data.useSavepoints =
              data.db.isUsingRowSavepoints(getTransformMeta().isDoingErrorHandling());
          // A failed row in a batch can't be undone on its own: with savepoints, no batch.
          data.batchMode =
              meta.isUseBatchUpdate()
                  && !data.useSavepoints
                  && data.commitSize > 0
                  && data.db.getUseBatchInsert(true);
          if (meta.isUseBatchUpdate() && data.useSavepoints) {
            logBasic(BaseMessages.getString(PKG, "Update.Log.BatchOffForErrorHandling"));
          }
        }

        return true;
      } catch (HopException ke) {
        logError(BaseMessages.getString(PKG, "Update.Log.ErrorOccurred") + ke.getMessage());
        setErrors(1);
        stopAll();
      }
    }
    return false;
  }

  @Override
  public void batchComplete() throws HopException {
    // This is needed to properly handle transactions when we are using SingleThreadedExecutor
    if (data.batchMode) {
      flushBatch();
    }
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
        logError(BaseMessages.getString(PKG, "Update.Log.ErrorInTransform"), e);
        setErrors(1);
      }
    }
    if (data.batch != null) {
      // The statements a batch of several rows per statement prepared itself.
      data.batch.close();
    }
    // This is needed to properly handle transactions when we are using SingleThreadedExecutor
    commitBatch(true);
    super.dispose();
  }

  private void commitBatch(boolean dispose) {
    if (data.db != null) {
      try {
        if (!data.db.isAutoCommit()) {
          if (getErrors() == 0) {
            if (dispose) {
              if (data.batchMode && !data.batchBuffer.isEmpty()) {
                // Stopped before the end of the input: run what is left, as before.
                flushBatchOrStop();
              }
              // The batch is empty by now. Leave both statement closes to disposal cleanup.
              data.db.emptyAndCommit(data.prepStatementUpdate, false, 0, false);
            } else {
              data.db.commit();
            }
          } else {
            data.db.rollback();
          }
        }
      } catch (HopDatabaseException e) {
        logError(
            BaseMessages.getString(PKG, "Update.Log.UnableToCommitUpdateConnection")
                + data.db
                + "] :"
                + e.toString());
        setErrors(1);
      } finally {
        if (dispose) {
          for (PreparedStatement statement :
              new PreparedStatement[] {data.prepStatementUpdate, data.prepStatementLookup}) {
            if (statement != null) {
              try {
                data.db.closePreparedStatement(statement);
              } catch (Exception e) {
                logError("Unable to close a prepared statement", e);
                setErrors(1);
              }
            }
          }
          data.prepStatementUpdate = null;
          data.prepStatementLookup = null;
          data.db.disconnect();
          data.db = null;
        }
      }
    }
  }
}
