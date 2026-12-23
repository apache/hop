/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.core.database;

import com.google.common.collect.MapMaker;
import java.lang.ref.WeakReference;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.concurrent.ConcurrentMap;

/** Runtime cache for JDBC parameter descriptions, not driver objects or Hop row layouts. */
public final class PreparedStatementParameterTypes {
  // Oracle bind types can use a different policy from the standard JDBC metadata lookup.
  private static final StatementCache<int[]> BIND_TYPES = new StatementCache<>();
  private static final StatementCache<JdbcParameter[]> JDBC_PARAMETERS = new StatementCache<>();
  private static final Resolver<JdbcParameter[]> JDBC_RESOLVER =
      PreparedStatementParameterTypes::describeJdbcParameters;

  private PreparedStatementParameterTypes() {}

  @FunctionalInterface
  public interface Resolver<T> {
    /** Resolves a snapshot for the statement. Exceptions leave the statement unresolved. */
    T describe(PreparedStatement statement) throws SQLException;
  }

  record JdbcParameter(int type, int precision, int scale) {}

  static JdbcParameter[] getJdbcParameters(final PreparedStatement statement, final boolean cache)
      throws SQLException {
    return cache
        ? JDBC_PARAMETERS.get(statement, JDBC_RESOLVER)
        : JDBC_RESOLVER.describe(statement);
  }

  private static JdbcParameter[] describeJdbcParameters(final PreparedStatement statement)
      throws SQLException {
    final var metadata = statement.getParameterMetaData();
    final var parameters = new JdbcParameter[metadata.getParameterCount()];
    for (int i = 0; i < parameters.length; i++) {
      final int index = i + 1;
      parameters[i] =
          new JdbcParameter(
              metadata.getParameterType(index),
              metadata.getPrecision(index),
              metadata.getScale(index));
    }
    return parameters;
  }

  static int get(final PreparedStatement statement, final int index, final Resolver<int[]> resolver)
      throws SQLException {
    return typeAt(BIND_TYPES.get(statement, resolver), index);
  }

  static int resolveUncached(
      final PreparedStatement statement, final int index, final Resolver<int[]> resolver)
      throws SQLException {
    checkInterrupted();
    return typeAt(resolver.describe(statement), index);
  }

  private static int typeAt(final int[] types, final int index) {
    return index >= 1 && index <= types.length ? types[index - 1] : Types.OTHER;
  }

  static void forget(final PreparedStatement statement) {
    BIND_TYPES.entries.remove(statement);
    JDBC_PARAMETERS.entries.remove(statement);
  }

  private static void checkInterrupted() throws SQLException {
    if (Thread.currentThread().isInterrupted()) {
      throw new SQLException("Interrupted before resolving bind parameter types");
    }
  }

  private static final class StatementCache<T> {
    // Hop evicts at close. Weak identity keys cover statements closed outside Hop's lifecycle.
    private final ConcurrentMap<PreparedStatement, StatementDescription<T>> entries =
        new MapMaker().weakKeys().makeMap();

    private T get(final PreparedStatement statement, final Resolver<T> resolver)
        throws SQLException {
      var entry = entries.get(statement);
      if (entry == null) {
        entry = entries.computeIfAbsent(statement, key -> new StatementDescription<>());
      }
      return entry.get(statement, resolver);
    }
  }

  private static final class StatementDescription<T> {
    @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
    private volatile Description<T> description;

    private T get(final PreparedStatement statement, final Resolver<T> resolver)
        throws SQLException {
      final var cached = description;
      if (cached != null && cached.resolver().refersTo(resolver)) {
        return cached.value();
      }
      // An already interrupted caller should not wait for an unresolved description.
      checkInterrupted();
      // Resolve outside the map's update operation so other statements do not wait on JDBC.
      synchronized (this) {
        // If the binding policy changes, replace the description rather than keeping both.
        if (description == null || !description.resolver().refersTo(resolver)) {
          checkInterrupted();
          description =
              new Description<>(new WeakReference<>(resolver), resolver.describe(statement));
        }
        return description.value();
      }
    }
  }

  // Even a resolver that captures the statement or connection must not keep the key alive.
  private record Description<T>(WeakReference<Resolver<T>> resolver, T value) {}
}
