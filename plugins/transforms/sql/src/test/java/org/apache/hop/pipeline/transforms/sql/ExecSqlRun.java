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

package org.apache.hop.pipeline.transforms.sql;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.stream.Collectors;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.map.DatabaseConnectionMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Runs one Execute SQL, executed for each row with bind parameters, end to end (init, processRow
 * until done, dispose) against a real database, and records everything it can be observed doing:
 * the rows on the main output and on the error hop (with the error fields), when they left, and the
 * transform's counters.
 *
 * <p>The main output and the error hop are real row sets, so the engine's own {@code putRow} and
 * {@code putError} run and update the counters as they would in a pipeline. The loop is the one of
 * the engine's run thread: processRow until it returns false or the transform is stopped, then
 * dispose; an exception out of processRow sets the errors and stops the transform, as there.
 */
final class ExecSqlRun {

  static final String TRANSFORM = "execute sql";
  static final String ERROR_TARGET = "execute sql errors";
  static final String NR_ERRORS = "nr_errors";
  static final String ERROR_DESCRIPTIONS = "error_descriptions";
  static final String ERROR_FIELDS = "error_fields";
  static final String ERROR_CODES = "error_codes";

  /** The fields that receive the counts of each row. */
  static final String INSERTED = "ins";

  static final String UPDATED = "upd";
  static final String DELETED = "del";
  static final String READ = "rd";

  /** Something to do after the transform processed a row. */
  @FunctionalInterface
  interface IAfterRow {
    /**
     * @param processed how many times processRow returned true so far
     */
    void after(int processed, ExecSql transform) throws Exception;
  }

  private final DatabaseMeta databaseMeta;
  private String sql;
  private final List<String> arguments = new ArrayList<>();
  private int commitSize = 100;
  private boolean errorHop;
  private String recovery;
  private String connectionGroup;
  private IAfterRow afterRow = (processed, transform) -> {};
  private final Map<String, String> variables = new LinkedHashMap<>();

  private ExecSqlRun(DatabaseMeta databaseMeta) {
    this.databaseMeta = databaseMeta;
  }

  static ExecSqlRun on(DatabaseMeta databaseMeta) {
    return new ExecSqlRun(databaseMeta);
  }

  /** The SQL, executed for every row with the given fields as its bind parameters, in order. */
  ExecSqlRun sql(String sql, String... arguments) {
    this.sql = sql;
    this.arguments.clear();
    this.arguments.addAll(List.of(arguments));
    return this;
  }

  ExecSqlRun commitSize(int commitSize) {
    this.commitSize = commitSize;
    return this;
  }

  ExecSqlRun errorHop(boolean errorHop) {
    this.errorHop = errorHop;
    return this;
  }

  /** Sets the variable HOP_DATABASE_BATCH_RECOVERY for the run; null (the default) leaves it. */
  ExecSqlRun recovery(String recovery) {
    this.recovery = recovery;
    return this;
  }

  /** Sets a variable on the transform before it is initialized. */
  ExecSqlRun variable(String name, String value) {
    variables.put(name, value);
    return this;
  }

  ExecSqlRun afterRow(IAfterRow afterRow) {
    this.afterRow = afterRow;
    return this;
  }

  /**
   * Runs the transform the way a transactional pipeline does: its database joins this connection
   * group, whose transaction is committed (or rolled back when the transform failed) after the
   * transform is disposed. Register the extension point of {@code
   * SharedConnectionRun.registerConnectionGroupExtensionPoint()} first.
   */
  ExecSqlRun connectionGroup(String connectionGroup) {
    this.connectionGroup = connectionGroup;
    return this;
  }

  /** What one run did. */
  static final class Result {
    boolean initialized;

    /** Whether the transform set a savepoint per row, as decided once the first row was read. */
    boolean useSavepoints;

    /** Whether the rows ran in a row window instead, as decided once the first row was read. */
    boolean window;

    final List<Object[]> output = new ArrayList<>();
    IRowMeta outputRowMeta;
    final List<Object[]> errors = new ArrayList<>();
    IRowMeta errorRowMeta;

    /**
     * How many rows had gone to the main output, and to the error hop, each time the transform read
     * a row (and once more when it found the end of the input). This shows when rows leave.
     */
    final List<Integer> outputSizeAtRead = new ArrayList<>();

    final List<Integer> errorSizeAtRead = new ArrayList<>();

    long linesRead;
    long linesWritten;
    long linesOutput;
    long linesUpdated;
    long linesRejected;
    long errorCount;
    boolean stopped;

    /** What processRow threw, if anything. */
    Throwable thrown;

    /** The value of the first field of every main output row, in order. */
    List<Object> outputKeys() {
      return output.stream().map(r -> r[0]).collect(Collectors.toList());
    }

    /** The value of the first field of every error row, in order. */
    List<Object> errorKeys() {
      return errors.stream().map(r -> r[0]).collect(Collectors.toList());
    }

    /** A field of every main output row, in order. */
    List<Object> outputField(String name) {
      return output.stream()
          .map(r -> r[outputRowMeta.indexOfValue(name)])
          .collect(Collectors.toList());
    }

    List<Object> errorField(String name) {
      return errors.stream()
          .map(r -> r[errorRowMeta.indexOfValue(name)])
          .collect(Collectors.toList());
    }

    List<String> errorDescriptions() {
      return errorField(ERROR_DESCRIPTIONS).stream()
          .map(String.class::cast)
          .collect(Collectors.toList());
    }

    List<Object> errorCodes() {
      return errorField(ERROR_CODES);
    }
  }

  Result run(IRowMeta inputRowMeta, List<Object[]> rows) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta);
    pipelineMeta.setMetadataProvider(metadataProvider);

    ExecSqlMeta meta = new ExecSqlMeta();
    meta.setDefault();
    meta.setConnection(databaseMeta.getName());
    meta.setSql(sql);
    meta.setSingleStatement(true);
    meta.setExecutedEachInputRow(true);
    meta.setParams(true);
    for (String argument : arguments) {
      meta.getArguments().add(new ExecSqlArgumentItem(argument));
    }
    meta.setCommitSize(Integer.toString(commitSize));
    meta.setInsertField(INSERTED);
    meta.setUpdateField(UPDATED);
    meta.setDeleteField(DELETED);
    meta.setReadField(READ);

    TransformMeta transformMeta = new TransformMeta(TRANSFORM, meta);
    pipelineMeta.addTransform(transformMeta);

    LocalPipelineEngine pipeline = new LocalPipelineEngine();
    // putRow waits up to three seconds for a pipeline to start running
    pipeline.setRunning(true);
    // The row sets are only read after the run: keep putRow from pausing a millisecond per row, as
    // it does for a row set that is nearly full, so that large runs can be timed
    pipeline.setRowSetSize(Integer.MAX_VALUE / 2);

    Queue<Object[]> input = new ArrayDeque<>();
    for (Object[] row : rows) {
      input.add(row.clone());
    }
    IRowSet mainRowSet = new QueueRowSet();
    mainRowSet.setThreadNameFromToCopy(TRANSFORM, 0, "main", 0);
    IRowSet errorRowSet = errorHop ? new QueueRowSet() : null;
    Result result = new Result();

    ExecSqlData data = new ExecSqlData();
    ExecSql transform =
        new ExecSql(transformMeta, meta, data, 0, pipelineMeta, pipeline) {
          @Override
          public IRowMeta getInputRowMeta() {
            return inputRowMeta;
          }

          @Override
          public Object[] getRow() {
            result.outputSizeAtRead.add(mainRowSet.size());
            result.errorSizeAtRead.add(errorRowSet == null ? 0 : errorRowSet.size());
            Object[] row = input.poll();
            if (row != null) {
              // As the engine's getRow does
              incrementLinesRead();
            }
            return row;
          }
        };
    transform.addRowSetToOutputRowSets(mainRowSet);

    if (errorHop) {
      TransformMeta target = new TransformMeta(ERROR_TARGET, new ExecSqlMeta());
      pipelineMeta.addTransform(target);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(transformMeta, target));
      TransformErrorMeta errorMeta =
          new TransformErrorMeta(
              transformMeta, target, NR_ERRORS, ERROR_DESCRIPTIONS, ERROR_FIELDS, ERROR_CODES);
      errorMeta.setEnabled(true);
      transformMeta.setTransformErrorMeta(errorMeta);

      errorRowSet.setThreadNameFromToCopy(TRANSFORM, 0, ERROR_TARGET, 0);
      transform.addRowSetToOutputRowSets(errorRowSet);
      transform.identifyErrorOutput();
    }

    if (recovery != null) {
      transform.setVariable(Const.HOP_DATABASE_BATCH_RECOVERY, recovery);
    }
    variables.forEach(transform::setVariable);
    if (connectionGroup != null) {
      transform.getExtensionDataMap().put(Const.CONNECTION_GROUP, connectionGroup);
    }
    result.initialized = transform.init();
    try {
      if (result.initialized) {
        // The loop of the engine's run thread, with a hook between two rows
        int processed = 0;
        while (transform.processRow() && !transform.isStopped()) {
          afterRow.after(++processed, transform);
          if (transform.isStopped()) {
            break;
          }
        }
      }
    } catch (Exception e) {
      result.thrown = e;
      transform.setErrors(1);
      transform.stopAll();
    } finally {
      // Decided on the first row
      result.useSavepoints = data.useSavepoints;
      result.window = data.window != null;
      transform.dispose();
      if (connectionGroup != null) {
        endTransaction(transform.getErrors() == 0);
      }
    }

    drain(mainRowSet, result.output);
    result.outputRowMeta = mainRowSet.getRowMeta();
    if (errorRowSet != null) {
      drain(errorRowSet, result.errors);
      result.errorRowMeta = errorRowSet.getRowMeta();
    }
    result.linesRead = transform.getLinesRead();
    result.linesWritten = transform.getLinesWritten();
    result.linesOutput = transform.getLinesOutput();
    result.linesUpdated = transform.getLinesUpdated();
    result.linesRejected = transform.getLinesRejected();
    result.errorCount = transform.getErrors();
    result.stopped = transform.isStopped();
    return result;
  }

  /** Commits or rolls back the transaction of {@link #connectionGroup}, as the pipeline would. */
  private void endTransaction(boolean commit) throws HopException {
    for (Database database : DatabaseConnectionMap.getInstance().getDatabases(connectionGroup)) {
      try {
        if (commit) {
          database.commit(true);
        } else {
          database.rollback(true);
        }
      } finally {
        database.closeConnectionOnly();
      }
    }
  }

  private static void drain(IRowSet rowSet, List<Object[]> into) {
    Object[] row;
    while ((row = rowSet.getRowImmediate()) != null) {
      into.add(row);
    }
  }

  // Database helpers

  static void execute(DatabaseMeta databaseMeta, String... statements) throws Exception {
    try (Database db = new Database(new LoggingObject("setup"), new Variables(), databaseMeta)) {
      db.connect();
      for (String statement : statements) {
        db.execStatement(statement);
      }
    }
  }

  /** The rows of a query, each row joined as "a:b:c". */
  static List<String> query(DatabaseMeta databaseMeta, String sql) throws Exception {
    try (Database db = new Database(new LoggingObject("check"), new Variables(), databaseMeta)) {
      db.connect();
      List<String> lines = new ArrayList<>();
      List<Object[]> rows = db.getRows(sql, -1);
      int columns = db.getReturnRowMeta().size();
      for (Object[] row : rows) {
        StringBuilder line = new StringBuilder();
        for (int i = 0; i < columns; i++) {
          if (i > 0) {
            line.append(':');
          }
          line.append(row[i]);
        }
        lines.add(line.toString());
      }
      return lines;
    }
  }
}
