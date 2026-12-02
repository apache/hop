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

package org.apache.hop.junit.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.batch.IBatchRowListener;
import org.apache.hop.core.database.batch.RecoverableRowWindow;
import org.apache.hop.core.exception.HopDatabaseException;

/**
 * Runs a {@link RecoverableRowWindow} against a real JDBC driver and checks that the rows it
 * reports as written are exactly the rows the table holds afterwards. With a contract that keeps
 * the transaction after a failed statement this proves the driver really has statement-level
 * atomicity: if a failed row took the earlier rows of its window with it, they would be reported as
 * written but missing from the table.
 */
public final class RealDriverRowWindowScenario {

  private RealDriverRowWindowScenario() {}

  /** The outcome of one run. */
  public record Outcome(
      Set<Integer> written, Set<Integer> rejected, Set<Integer> inTable, long executions) {}

  /**
   * Inserts keys {@code 0..rows-1} row by row in windows of {@code commitSize} into a fresh table
   * in which {@code duplicates} already exist, and asserts the outcome.
   *
   * @param connection an open connection; auto-commit is switched off
   * @param tableName a table name that does not exist yet; it is created and dropped
   * @param contract the contract to recover by
   * @param rows how many rows to insert
   * @param commitSize the rows per window
   * @param duplicates keys that already exist, so their inserts fail
   * @return what happened, already checked
   */
  public static Outcome run(
      Connection connection,
      String tableName,
      BatchFailureContract contract,
      int rows,
      int commitSize,
      int... duplicates)
      throws Exception {
    connection.setAutoCommit(false);
    String insertSql = "INSERT INTO " + tableName + " (ID) VALUES (?)";
    execute(connection, "CREATE TABLE " + tableName + " (ID INTEGER NOT NULL PRIMARY KEY)");
    connection.commit();
    try {
      try (PreparedStatement seed = connection.prepareStatement(insertSql)) {
        for (int key : duplicates) {
          seed.setInt(1, key);
          seed.executeUpdate();
        }
      }
      connection.commit();

      Set<Integer> written = new TreeSet<>();
      Set<Integer> rejected = new TreeSet<>();
      List<Integer> order = new ArrayList<>();
      long executions;
      try (PreparedStatement insert = connection.prepareStatement(insertSql)) {
        RecoverableRowWindow window =
            new RecoverableRowWindow(
                connection, contract, connection.getMetaData().supportsTransactions(), commitSize);
        RecoverableRowWindow.Target target =
            window
                .target(
                    insert,
                    (statement, row) -> {
                      try {
                        statement.setInt(1, (Integer) row[0]);
                      } catch (SQLException e) {
                        throw new HopDatabaseException(e);
                      }
                    },
                    new IBatchRowListener() {
                      @Override
                      public void rowWritten(Object[] outputRow) {
                        written.add((Integer) outputRow[0]);
                        order.add((Integer) outputRow[0]);
                      }

                      @Override
                      public void rowRejected(
                          Object[] outputRow, String message, boolean attempted) {
                        rejected.add((Integer) outputRow[0]);
                        order.add((Integer) outputRow[0]);
                      }
                    })
                .withStatementFactory(() -> connection.prepareStatement(insertSql));
        for (int i = 0; i < rows; i++) {
          window.add(target, new Object[] {i}, new Object[] {i});
        }
        window.commit();
        executions = window.getExecutions();
        if (target.getStatement() != insert) {
          target.getStatement().close();
        }
      }

      Set<Integer> inTable = new TreeSet<>();
      try (Statement statement = connection.createStatement();
          ResultSet resultSet = statement.executeQuery("SELECT ID FROM " + tableName)) {
        while (resultSet.next()) {
          inTable.add(resultSet.getInt(1));
        }
      }
      connection.commit();

      Set<Integer> expectedRejected = new TreeSet<>();
      for (int key : duplicates) {
        if (key < rows) {
          expectedRejected.add(key);
        }
      }
      Set<Integer> insertedByWindow = new TreeSet<>(inTable);
      for (int key : duplicates) {
        insertedByWindow.remove(key);
      }
      assertEquals(insertedByWindow, written, "rows reported as written must be the rows inserted");
      assertEquals(expectedRejected, rejected, "exactly the duplicates must be rejected");
      List<Integer> expectedOrder = new ArrayList<>();
      for (int i = 0; i < rows; i++) {
        expectedOrder.add(i);
      }
      assertEquals(expectedOrder, order, "every row must be reported exactly once, in order");
      return new Outcome(written, rejected, inTable, executions);
    } finally {
      try {
        connection.rollback();
      } catch (SQLException e) {
        // nothing pending
      }
      execute(connection, "DROP TABLE " + tableName);
      connection.commit();
    }
  }

  private static void execute(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}
