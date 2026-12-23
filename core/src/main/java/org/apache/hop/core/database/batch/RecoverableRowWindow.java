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

package org.apache.hop.core.database.batch;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;

/**
 * Row by row writing with an error hop, at one round trip per row, on any database: also on those
 * where a failed statement aborts the whole transaction (PostgreSQL and look-alikes), which used to
 * need a savepoint around every row.
 *
 * <p>Every row is executed as soon as it is added, with no savepoint. The rows of one window, up to
 * the commit size, are committed together, and only then reported to their {@link
 * IBatchRowListener}: a row is never passed on before the database committed it. When a row fails:
 *
 * <ul>
 *   <li>On a {@link BatchFailureContract#MARKS_FAILED_ROWS} or {@link
 *       BatchFailureContract#KEEPS_PREFIX} connection a failed statement is rolled back on its own
 *       (statement-level atomicity, measured on SQL Server, MySQL, H2, Oracle and Derby), so only
 *       that row is rejected and the window carries on.
 *   <li>On a {@link BatchFailureContract#LOSES_WHOLE_BATCH} or {@link BatchFailureContract#UNKNOWN}
 *       connection, and on any connection when the database says it rolled the transaction back
 *       (SQLState class 40: deadlock, serialization failure) or that the transaction is aborted
 *       (25P02), the window is rolled back. Its earlier rows are replayed as one JDBC batch per run
 *       of rows on the same statement, through a {@link RecoverableBatch} that deals with any
 *       further failure, and the failing row is rejected. Replayed rows are reported once, when the
 *       replay commits them.
 * </ul>
 *
 * <p>A written row is reported with its update count, see {@link
 * IBatchRowListener#rowWritten(Object[], int)}: the result of its own {@code executeUpdate()}, or
 * for a replayed row its entry in the counts of the replay batch that committed it.
 *
 * <p>A window can write through several prepared statements on the same connection, one {@link
 * Target} each (an INSERT and an UPDATE, say). Rows are replayed in the order they were added,
 * across targets.
 *
 * <p>Rolling back is only safe because the transaction holds nothing but this window's rows:
 * callers must not write anything else on the connection between commits, and must not use this
 * class on a connection in a connection group (a transactional pipeline) or in auto-commit mode.
 * {@link #of(Database, BatchSupport, int)} refuses both. Work the transaction already holds when
 * the first row is added, such as the truncate of the table before the first row, is kept out of
 * reach of the rollbacks: the window sets a savepoint first and rolls back to it until its first
 * commit (a database without savepoints commits that work instead), as {@link RecoverableBatch}
 * does.
 */
public class RecoverableRowWindow {

  private final Connection connection;
  private final BatchFailureContract contract;
  private final boolean transactional;
  private final int commitSize;
  private RecoverableBatch.IFailedEntryLocator failedEntryLocator;

  private final List<Entry> entries = new ArrayList<>();

  /**
   * True until the first row is added: the transaction may hold work from before the window, which
   * {@link #protectEarlierWork()} keeps out of reach of the rollbacks.
   */
  private boolean first = true;

  /**
   * Set before the first row, until the first commit: a rollback goes back to it, so the work the
   * transaction held before the window stays.
   */
  private Savepoint savepoint;

  private long executions;
  private long commits;
  private long replays;
  private long rejectedRows;

  /**
   * @param connection the connection the statements belong to, not in auto-commit mode
   * @param contract how the connection behaves when a statement fails
   * @param transactional true if the connection supports transactions; without them every row is
   *     permanent once executed and a failure is never replayed
   * @param commitSize the number of rows per window; anything below 1 counts as 1
   */
  public RecoverableRowWindow(
      Connection connection, BatchFailureContract contract, boolean transactional, int commitSize) {
    this.connection = connection;
    this.contract = contract == null ? BatchFailureContract.UNKNOWN : contract;
    this.transactional = transactional;
    this.commitSize = Math.max(1, commitSize);
  }

  /**
   * Creates a window on an open {@link Database}, with the dialect's failed batch entry locator for
   * the replays.
   *
   * @param database the connected database, not in auto-commit mode nor in a connection group
   * @param support the resolved batch support of the connection
   * @param commitSize the number of rows per window
   * @throws HopDatabaseException if the connection is shared or in auto-commit mode
   */
  public static RecoverableRowWindow of(Database database, BatchSupport support, int commitSize)
      throws HopDatabaseException {
    if (!Utils.isEmpty(database.getConnectionGroup())) {
      throw new HopDatabaseException(
          "A recoverable row window can't be used on a connection shared by a transactional"
              + " pipeline");
    }
    if (database.isAutoCommit()) {
      throw new HopDatabaseException(
          "A recoverable row window needs a connection with auto-commit switched off");
    }
    boolean transactional;
    try {
      transactional = database.getDatabaseMetaData().supportsTransactions();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to find out if the database supports transactions", e);
    }
    RecoverableRowWindow window =
        new RecoverableRowWindow(
            database.getConnection(), support.contract(), transactional, commitSize);
    if (database.getDatabaseMeta() != null && database.getDatabaseMeta().getIDatabase() != null) {
      IDatabase dialect = database.getDatabaseMeta().getIDatabase();
      window.withFailedEntryLocator(dialect::getFailedBatchEntry);
    }
    return window;
  }

  /**
   * Lets a replay find the failing row of a failed batch quickly, see {@link
   * RecoverableBatch#withFailedEntryLocator}.
   *
   * @return this window
   */
  public RecoverableRowWindow withFailedEntryLocator(
      RecoverableBatch.IFailedEntryLocator failedEntryLocator) {
    this.failedEntryLocator = failedEntryLocator;
    return this;
  }

  /**
   * Registers a statement the window writes through.
   *
   * @param statement the prepared statement
   * @param binder sets the statement's parameters from a bind row; called again for a replay
   * @param listener receives the verdict of every row written through this statement
   * @return the handle to add rows with
   */
  public Target target(
      PreparedStatement statement, IBatchRowBinder binder, IBatchRowListener listener) {
    return new Target(statement, binder, listener);
  }

  /** One prepared statement of the window, with the binder and listener of its rows. */
  public static final class Target {
    private PreparedStatement statement;
    private final IBatchRowBinder binder;
    private final IBatchRowListener listener;
    private RecoverableBatch.IStatementFactory statementFactory;
    private Function<SQLException, String> failureMessage = SQLException::toString;

    private Target(
        PreparedStatement statement, IBatchRowBinder binder, IBatchRowListener listener) {
      this.statement = statement;
      this.binder = binder;
      this.listener = listener;
    }

    /**
     * Some drivers (DuckDB among them) close a prepared statement when it fails. Give the target a
     * way to prepare it again.
     *
     * @return this target
     */
    public Target withStatementFactory(RecoverableBatch.IStatementFactory statementFactory) {
      this.statementFactory = statementFactory;
      return this;
    }

    /**
     * How the rejection of a row whose execution failed is described to its listener: by default
     * the driver's exception. A transform that wraps the driver's exception in its own when a row
     * fails otherwise can say so, so that its error rows read the same either way.
     *
     * @return this target
     */
    public Target withFailureMessage(Function<SQLException, String> failureMessage) {
      this.failureMessage = failureMessage;
      return this;
    }

    /**
     * @return the statement the target runs on now; it differs from the one it was created with
     *     when the driver closed that one and the target prepared it again
     */
    public PreparedStatement getStatement() {
      return statement;
    }

    private void ensureOpen() throws SQLException, HopDatabaseException {
      if (!statement.isClosed()) {
        return;
      }
      if (statementFactory == null) {
        throw new HopDatabaseException(
            "The database closed the prepared statement after a failure, and the row window has"
                + " no way to prepare it again");
      }
      statement = statementFactory.prepare();
    }
  }

  /**
   * A row of the window: executed and waiting for the commit, with the update count of that
   * execution, or already refused.
   */
  @SuppressWarnings("java:S6218") // a value holder, never compared or hashed
  private record Entry(
      Target target, Object[] bindRow, Object[] outputRow, String rejection, int count) {
    Entry(Target target, Object[] bindRow, Object[] outputRow, String rejection) {
      this(target, bindRow, outputRow, rejection, Statement.SUCCESS_NO_INFO);
    }

    boolean executed() {
      return rejection == null;
    }
  }

  /**
   * Executes a row now and reports it once the window is committed. A failure is recovered: only
   * the failing row is rejected. The window is committed when it reaches the commit size.
   *
   * @param target the statement to execute the row on
   * @param bindRow the values for the statement's parameters
   * @param outputRow the row to report back once its fate is known
   */
  public void add(Target target, Object[] bindRow, Object[] outputRow) throws HopException {
    add(target, bindRow, outputRow, true);
  }

  /**
   * Executes a row now and reports it once the window is committed, for a transform without an
   * error hop: a failure rolls the window back, drops its rows without reporting them and is
   * thrown. The window is committed with {@link #commitOrFail()} when it reaches the commit size.
   *
   * @throws HopDatabaseException if the row or the commit fails
   */
  public void addOrFail(Target target, Object[] bindRow, Object[] outputRow) throws HopException {
    add(target, bindRow, outputRow, false);
  }

  private void add(Target target, Object[] bindRow, Object[] outputRow, boolean recover)
      throws HopException {
    protectEarlierWork();
    try {
      target.ensureOpen();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to prepare the statement again", e);
    }
    try {
      target.binder.bind(target.statement, bindRow);
    } catch (HopDatabaseException e) {
      // Nothing reached the database: the row is refused, the transaction is untouched.
      if (!recover) {
        fail(e);
      }
      entries.add(new Entry(target, bindRow, outputRow, e.toString()));
      commitIfFull(recover);
      return;
    }
    int count;
    try {
      executions++;
      count = target.statement.executeUpdate();
    } catch (SQLException e) {
      if (!recover) {
        fail(new HopDatabaseException("Error executing a row", e));
      }
      failed(new Entry(target, bindRow, outputRow, target.failureMessage.apply(e)), e);
      commitIfFull(true);
      return;
    }
    entries.add(new Entry(target, bindRow, outputRow, null, count));
    commitIfFull(recover);
  }

  /**
   * Rejects a row whose own statement failed outside the window but on the same connection, a
   * lookup for instance. On a connection where that failure aborted the transaction the window is
   * rolled back and replayed, as for a row of its own.
   *
   * @param target the target whose listener receives the rejection
   * @param outputRow the rejected row
   * @param failure what went wrong
   */
  public void reject(Target target, Object[] outputRow, Exception failure) throws HopException {
    protectEarlierWork();
    Entry entry = new Entry(target, null, outputRow, failure.toString());
    SQLException sqlFailure = sqlException(failure);
    if (sqlFailure != null) {
      failed(entry, sqlFailure);
    } else {
      entries.add(entry);
    }
    commitIfFull(true);
  }

  private void failed(Entry entry, SQLException failure) throws HopException {
    if (!transactional || !abortsTransaction(failure)) {
      // The database undid the failed statement on its own; the rows before it still stand.
      entries.add(entry);
      return;
    }
    replays++;
    boolean earlierWork = rollback();
    replay();
    if (earlierWork) {
      // The replay committed the work from before the window with its rows; without rows to
      // replay the transaction still holds it, and its savepoint is gone. Commit it, so that from
      // here on the transaction holds nothing but window rows.
      try {
        commitIfTransactional();
      } catch (SQLException e) {
        throw new HopDatabaseException("Unable to commit after a replayed row window", e);
      }
    }
    report(entry);
  }

  /**
   * Keeps the work the transaction holds before the first row out of reach of the rollbacks: a
   * savepoint to roll back to, or, without savepoints, a commit.
   */
  private void protectEarlierWork() throws HopDatabaseException {
    if (!first) {
      return;
    }
    first = false;
    if (!transactional) {
      return;
    }
    try {
      if (connection.getMetaData().supportsSavepoints()) {
        savepoint = connection.setSavepoint();
      } else {
        connection.commit();
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to prepare the transaction for a row window", e);
    }
  }

  /**
   * Whether a failed statement took the rest of the transaction with it. Statement-level atomicity,
   * measured on the contracts that trust their counts, keeps the earlier statements; anything
   * unmeasured is assumed to lose them. Some failures roll back the transaction on every database.
   */
  private boolean abortsTransaction(SQLException failure) {
    if (contract != BatchFailureContract.MARKS_FAILED_ROWS
        && contract != BatchFailureContract.KEEPS_PREFIX) {
      return true;
    }
    for (SQLException e = failure; e != null; e = nextOrNull(e)) {
      String state = e.getSQLState();
      if (state != null && (state.startsWith("40") || "25P02".equals(state))) {
        return true;
      }
    }
    return false;
  }

  private static SQLException nextOrNull(SQLException e) {
    SQLException next = e.getNextException();
    return next == e ? null : next;
  }

  private static SQLException sqlException(Throwable failure) {
    for (Throwable t = failure; t != null; t = t.getCause() == t ? null : t.getCause()) {
      if (t instanceof SQLException sql) {
        return sql;
      }
    }
    return null;
  }

  private void commitIfFull(boolean recover) throws HopException {
    if (entries.size() >= commitSize) {
      if (recover) {
        commit();
      } else {
        commitOrFail();
      }
    }
  }

  /**
   * Commits the window and reports its rows, in the order they were added. If the commit itself
   * fails the window is replayed, so the rows the database does accept are still written.
   */
  public void commit() throws HopException {
    if (entries.isEmpty()) {
      return;
    }
    try {
      commitIfTransactional();
    } catch (SQLException e) {
      // A deferred constraint or a serialization failure at commit time: the transaction is gone.
      replays++;
      rollbackQuietly();
      replay();
      return;
    }
    List<Entry> committed = new ArrayList<>(entries);
    entries.clear();
    for (Entry entry : committed) {
      report(entry);
    }
  }

  /**
   * Commits the window and reports its rows, or rolls it back and throws when the commit fails.
   *
   * @throws HopDatabaseException if the commit fails
   */
  public void commitOrFail() throws HopException {
    if (entries.isEmpty()) {
      return;
    }
    try {
      commitIfTransactional();
    } catch (SQLException e) {
      fail(new HopDatabaseException("Unable to commit the rows of a row window", e));
    }
    List<Entry> committed = new ArrayList<>(entries);
    entries.clear();
    for (Entry entry : committed) {
      report(entry);
    }
  }

  /** Rolls back, drops the window's rows without reporting them, and throws. */
  private void fail(HopDatabaseException failure) throws HopException {
    if (transactional) {
      discard();
    } else {
      // Without transactions what was executed is in the database: say so before failing.
      List<Entry> applied = new ArrayList<>(entries);
      entries.clear();
      for (Entry entry : applied) {
        report(entry);
      }
    }
    throw failure;
  }

  /**
   * Rolls the window back and drops its rows without reporting them. Use it when the transform
   * stops.
   *
   * @return the output rows that were dropped, in the order they were added
   */
  public List<Object[]> discard() {
    if (transactional) {
      if (savepoint != null) {
        // Only the window's rows: what the transaction held before is the caller's to settle
        try {
          connection.rollback(savepoint);
        } catch (SQLException e) {
          // The failure that got us here is the error worth reporting.
        }
        releaseSavepointQuietly();
      } else {
        rollbackQuietly();
      }
    }
    List<Object[]> dropped = new ArrayList<>(entries.size());
    for (Entry entry : entries) {
      dropped.add(entry.outputRow());
    }
    entries.clear();
    return dropped;
  }

  /**
   * Runs the window's executed rows again after a rollback, one batch per run of rows on the same
   * target, and reports every row of the window in order. The window is empty afterwards.
   */
  private void replay() throws HopException {
    List<Entry> window = new ArrayList<>(entries);
    entries.clear();
    int i = 0;
    while (i < window.size()) {
      Entry entry = window.get(i);
      if (!entry.executed()) {
        report(entry);
        i++;
        continue;
      }
      int end = i + 1;
      while (end < window.size()
          && window.get(end).executed()
          && window.get(end).target() == entry.target()) {
        end++;
      }
      replayRun(entry.target(), window.subList(i, end));
      i = end;
    }
  }

  private void replayRun(Target target, List<Entry> run) throws HopException {
    if (contract == BatchFailureContract.NO_BATCH_SUPPORT) {
      for (Entry entry : run) {
        replaySingle(target, entry);
      }
      return;
    }
    RecoverableBatch batch =
        new RecoverableBatch(connection, target.statement, target.binder, contract, true)
            .withStatementFactory(target.statementFactory)
            .withFailedEntryLocator(failedEntryLocator);
    try {
      for (Entry entry : run) {
        batch.add(entry.bindRow(), entry.outputRow());
      }
      batch.flush(target.listener);
    } finally {
      executions += batch.getExecutions();
      rejectedRows += batch.getRejectedRows();
      target.statement = batch.getStatement();
    }
  }

  /** Replays one row on a connection that can't batch, committed on its own. */
  private void replaySingle(Target target, Entry entry) throws HopException {
    int count;
    try {
      executions++;
      target.ensureOpen();
      target.binder.bind(target.statement, entry.bindRow());
      count = target.statement.executeUpdate();
      commitIfTransactional();
    } catch (SQLException e) {
      rollback();
      report(new Entry(target, entry.bindRow(), entry.outputRow(), target.failureMessage.apply(e)));
      return;
    }
    // The count of the run that is committed, not of the one that was rolled back.
    report(new Entry(target, entry.bindRow(), entry.outputRow(), null, count));
  }

  private void report(Entry entry) throws HopException {
    if (entry.executed()) {
      entry.target().listener.rowWritten(entry.outputRow(), entry.count());
    } else {
      rejectedRows++;
      entry.target().listener.rowRejected(entry.outputRow(), entry.rejection(), true);
    }
  }

  private void commitIfTransactional() throws SQLException {
    if (transactional) {
      commits++;
      connection.commit();
      // The commit ended the transaction and its savepoints: from here on it holds only window rows
      savepoint = null;
    }
  }

  /**
   * Undoes the window's rows: back to the savepoint before the first row while there is one, or the
   * whole transaction.
   *
   * @return true if the transaction still holds work from before the window
   */
  private boolean rollback() throws HopDatabaseException {
    try {
      if (savepoint != null) {
        connection.rollback(savepoint);
        releaseSavepointQuietly();
        return true;
      }
      connection.rollback();
      return false;
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to roll back a failed row window", e);
    }
  }

  private void rollbackQuietly() {
    savepoint = null;
    try {
      connection.rollback();
    } catch (SQLException e) {
      // The failure that got us here is the error worth reporting.
    }
  }

  private void releaseSavepointQuietly() {
    if (savepoint == null) {
      return;
    }
    try {
      connection.releaseSavepoint(savepoint);
    } catch (SQLException | RuntimeException e) {
      // The next commit or rollback ends it anyway.
    } finally {
      savepoint = null;
    }
  }

  /**
   * @return the number of rows added since the last commit
   */
  public int size() {
    return entries.size();
  }

  public boolean isEmpty() {
    return entries.isEmpty();
  }

  public BatchFailureContract getContract() {
    return contract;
  }

  /**
   * @return how many times a row or a replay batch was sent to the database
   */
  public long getExecutions() {
    return executions;
  }

  /**
   * @return how many commits the window sent itself; the commits of replay batches are not counted
   */
  public long getCommits() {
    return commits;
  }

  /**
   * @return how many times a window was rolled back and replayed
   */
  public long getReplays() {
    return replays;
  }

  /**
   * @return how many rows were rejected
   */
  public long getRejectedRows() {
    return rejectedRows;
  }

  @Override
  public String toString() {
    return "RecoverableRowWindow["
        + contract.name()
        + ", "
        + entries.size()
        + " pending"
        + (transactional ? "" : ", no transactions")
        + "]";
  }
}
