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

package org.apache.hop.relate;

import ai.relatedb.Database;
import ai.relatedb.RelateException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.GraphIndex;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphDialect;
import org.apache.hop.core.graph.IGraphTransaction;
import org.apache.hop.core.graph.IGraphTransactionWork;
import org.apache.hop.core.logging.ILogChannel;

/**
 * A session on a Relate store, which is shared with the other connections to the same store in this
 * JVM. Statements outside a transaction commit on their own. A transaction which loses a
 * write-write conflict to another connection is retried by {@link #executeWrite}, like the managed
 * transactions of the Neo4j driver.
 */
public class RelateGraphConnection implements IGraphConnection {

  /** How long {@link #executeWrite} retries a transaction which failed on a transient error. */
  static final long MAX_RETRY_MILLIS = 30_000L;

  private static final long INITIAL_RETRY_DELAY_MILLIS = 20L;
  private static final long MAX_RETRY_DELAY_MILLIS = 1_000L;

  private final RelateStores.Store store;
  private final Database.Connection session;
  private final String description;
  private final ILogChannel log;
  private boolean closed;

  RelateGraphConnection(
      RelateStores.Store store, Database.Connection session, String description, ILogChannel log) {
    this.store = store;
    this.session = session;
    this.description = description;
    this.log = log;
  }

  @Override
  public List<Map<String, Object>> execute(String statement, Map<String, Object> parameters)
      throws HopException {
    try {
      Database.Result result = session.query(statement, RelateValues.toParameters(parameters));
      List<Map<String, Object>> rows = new ArrayList<>(result.rows().size());
      for (List<Object> values : result.rows()) {
        rows.add(RelateValues.toRow(result.columns(), values));
      }
      return rows;
    } catch (RuntimeException e) {
      throw new HopException(
          "Error executing statement on Relate store " + description + ": " + statement, e);
    }
  }

  @Override
  public IGraphTransaction beginTransaction() throws HopException {
    try {
      session.begin();
    } catch (RuntimeException e) {
      throw new HopException(
          "Unable to begin a transaction on Relate store " + description + ": " + e.getMessage(),
          e);
    }
    return new RelateTransaction();
  }

  /** The explicit transaction of the session: Relate has one at a time per session. */
  private final class RelateTransaction implements IGraphTransaction {
    private boolean open = true;

    @Override
    public List<Map<String, Object>> execute(String statement, Map<String, Object> parameters)
        throws HopException {
      if (!open) {
        throw new HopException("The transaction on Relate store " + description + " is closed");
      }
      return RelateGraphConnection.this.execute(statement, parameters);
    }

    @Override
    public void commit() throws HopException {
      if (!open) {
        return;
      }
      open = false;
      try {
        session.commit();
      } catch (RuntimeException e) {
        rollbackQuietly();
        throw new HopException(
            "Unable to commit the transaction on Relate store " + description, e);
      }
    }

    @Override
    public void rollback() throws HopException {
      if (!open) {
        return;
      }
      open = false;
      try {
        session.rollback();
      } catch (RuntimeException e) {
        throw new HopException(
            "Unable to roll back the transaction on Relate store " + description, e);
      }
    }

    @Override
    public void close() throws HopException {
      rollback();
    }

    /**
     * End the transaction after a failed commit, if Relate left it open, so that the session can
     * begin the next one.
     */
    private void rollbackQuietly() {
      try {
        session.rollback();
      } catch (RuntimeException e) {
        // There was no transaction left to roll back: the commit error tells what went wrong
      }
    }
  }

  @Override
  public <T> T executeWrite(IGraphTransactionWork<T> work) throws HopException {
    long deadline = System.currentTimeMillis() + MAX_RETRY_MILLIS;
    long delay = INITIAL_RETRY_DELAY_MILLIS;
    int attempt = 1;
    while (true) {
      try (IGraphTransaction transaction = beginTransaction()) {
        T result = work.execute(transaction);
        transaction.commit();
        return result;
      } catch (HopException e) {
        if (!isTransient(e) || System.currentTimeMillis() + delay > deadline) {
          throw e;
        }
        if (log != null && log.isDetailed()) {
          log.logDetailed(
              "Retrying transaction "
                  + attempt
                  + " on Relate store "
                  + description
                  + " after a conflict with another transaction: "
                  + e.getMessage());
        }
        sleep(delay + ThreadLocalRandom.current().nextLong(delay / 2 + 1));
        delay = Math.min(delay * 2, MAX_RETRY_DELAY_MILLIS);
        attempt++;
      }
    }
  }

  private static void sleep(long millis) throws HopException {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Interrupted while waiting to retry a transaction", e);
    }
  }

  /**
   * True if running the same work again may succeed: the error, or one of its causes, is an error
   * Relate marks retryable, like a write-write conflict with another transaction.
   */
  static boolean isTransient(Throwable error) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof RelateException relateException && relateException.isRetryable()) {
        return true;
      }
    }
    return false;
  }

  @Override
  public List<GraphIndex> getIndexes() throws HopException {
    return RelateGraphDialect.toIndexes(execute("SHOW INDEXES", Map.of()));
  }

  @Override
  public IGraphDialect getGraphDialect() {
    return RelateGraphDialect.INSTANCE;
  }

  /** The store this connection works on, shared with the other connections to it. */
  RelateStores.Store getStore() {
    return store;
  }

  /** Close the session. The store closes when nothing else uses it. */
  @Override
  public void close() throws HopException {
    if (closed) {
      return;
    }
    closed = true;
    try {
      session.close();
    } catch (RuntimeException e) {
      throw new HopException("Error closing the session on Relate store " + description, e);
    } finally {
      RelateStores.release(store);
    }
  }
}
