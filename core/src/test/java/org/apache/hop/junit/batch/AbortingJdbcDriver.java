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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * A JDBC driver in front of another driver that makes its connections behave like PostgreSQL's
 * after a failed statement: once a statement fails outside auto-commit, every following statement
 * fails with SQLState {@code 25P02} until the transaction is rolled back, fully or to a savepoint,
 * and a commit of such a transaction rolls it back. With an H2 database behind it, a test dialect
 * can drive the savepoint paths of transforms in memory, as they run on PostgreSQL.
 *
 * <p>The URL is {@code jdbc:hop-aborting:} followed by the URL of the real driver without its
 * {@code jdbc:} prefix, for example {@code jdbc:hop-aborting:h2:mem:test}. Loading the class
 * registers the driver. {@link #stats(String)} counts, per database, what the connections did.
 */
public final class AbortingJdbcDriver implements Driver {

  public static final String PREFIX = "jdbc:hop-aborting:";

  private static final Map<String, Stats> STATS = new ConcurrentHashMap<>();

  static {
    try {
      DriverManager.registerDriver(new AbortingJdbcDriver());
    } catch (SQLException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** What the connections to one database did, counted since they were opened. */
  public static final class Stats {
    /** Savepoints set. */
    public final AtomicLong savepoints = new AtomicLong();

    /** Commits asked for, including those of an aborted transaction that rolled it back. */
    public final AtomicLong commits = new AtomicLong();

    /** Rollbacks asked for, full or to a savepoint. */
    public final AtomicLong rollbacks = new AtomicLong();

    /** Failed statements that aborted the transaction. */
    public final AtomicLong aborts = new AtomicLong();

    @Override
    public String toString() {
      return "savepoints="
          + savepoints
          + " commits="
          + commits
          + " rollbacks="
          + rollbacks
          + " aborts="
          + aborts;
    }
  }

  /**
   * @param url the URL as given to this driver, or the real driver's URL after the prefix
   * @return the counters of the database of that URL; the same object for every connection to it
   */
  public static Stats stats(String url) {
    String key = url.startsWith(PREFIX) ? url.substring(PREFIX.length()) : url;
    return STATS.computeIfAbsent(key, k -> new Stats());
  }

  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    if (!acceptsURL(url)) {
      return null;
    }
    Connection target = DriverManager.getConnection("jdbc:" + url.substring(PREFIX.length()), info);
    return new Aborting(target, stats(url)).connection;
  }

  @Override
  public boolean acceptsURL(String url) {
    return url != null && url.startsWith(PREFIX);
  }

  @Override
  public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
    return new DriverPropertyInfo[0];
  }

  @Override
  public int getMajorVersion() {
    return 1;
  }

  @Override
  public int getMinorVersion() {
    return 0;
  }

  @Override
  public boolean jdbcCompliant() {
    return false;
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    throw new SQLFeatureNotSupportedException();
  }

  /** One connection and the statements made on it, sharing the aborted state. */
  private static final class Aborting {
    private final Connection target;
    private final Stats stats;
    private final Connection connection;
    private boolean aborted;

    private Aborting(Connection target, Stats stats) {
      this.target = target;
      this.stats = stats;
      this.connection =
          (Connection)
              Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (proxy, method, args) -> onConnection(method, args));
    }

    private Object onConnection(Method method, Object[] args) throws Throwable {
      switch (method.getName()) {
        case "commit":
          stats.commits.incrementAndGet();
          if (aborted) {
            aborted = false;
            target.rollback();
            return null;
          }
          break;
        case "rollback":
          stats.rollbacks.incrementAndGet();
          Object rolledBack = invoke(target, method, args);
          aborted = false;
          return rolledBack;
        case "setSavepoint":
          stats.savepoints.incrementAndGet();
          break;
        default:
          break;
      }
      Object result = invoke(target, method, args);
      if (result instanceof CallableStatement statement) {
        return wrap(statement, CallableStatement.class);
      }
      if (result instanceof PreparedStatement statement) {
        return wrap(statement, PreparedStatement.class);
      }
      if (result instanceof Statement statement) {
        return wrap(statement, Statement.class);
      }
      return result;
    }

    private <T extends Statement> T wrap(T statement, Class<T> type) {
      return type.cast(
          Proxy.newProxyInstance(
              type.getClassLoader(),
              new Class<?>[] {type},
              (proxy, method, args) -> {
                if ("getConnection".equals(method.getName())) {
                  return connection;
                }
                if (!method.getName().startsWith("execute")) {
                  return invoke(statement, method, args);
                }
                if (aborted) {
                  throw new SQLException(
                      "current transaction is aborted, commands ignored until end of transaction"
                          + " block",
                      "25P02");
                }
                try {
                  return invoke(statement, method, args);
                } catch (SQLException e) {
                  if (!target.getAutoCommit()) {
                    aborted = true;
                    stats.aborts.incrementAndGet();
                  }
                  throw e;
                }
              }));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
      try {
        return method.invoke(target, args);
      } catch (InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }
}
