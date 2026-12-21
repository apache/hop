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

/** Runtime cache for JDBC bind types, not metadata objects or Hop row layouts. */
public final class PreparedStatementParameterTypes {
  // Hop evicts at close. Weak identity keys cover statements closed outside Hop's lifecycle.
  private static final ConcurrentMap<PreparedStatement, StatementTypes> ENTRIES =
      new MapMaker().weakKeys().makeMap();

  private PreparedStatementParameterTypes() {}

  @FunctionalInterface
  public interface Resolver {
    /**
     * Returns the JDBC types in parameter order, or an empty array if unknown. The cache takes
     * ownership of the array. Exceptions leave the statement unresolved and can be retried.
     */
    int[] describe(PreparedStatement statement) throws SQLException;
  }

  static int get(final PreparedStatement statement, final int index, final Resolver resolver)
      throws SQLException {
    var entry = ENTRIES.get(statement);
    if (entry == null) {
      entry = ENTRIES.computeIfAbsent(statement, key -> new StatementTypes());
    }
    return typeAt(entry.get(statement, resolver), index);
  }

  static int resolveUncached(
      final PreparedStatement statement, final int index, final Resolver resolver)
      throws SQLException {
    checkInterrupted();
    return typeAt(resolver.describe(statement), index);
  }

  private static int typeAt(final int[] types, final int index) {
    return index >= 1 && index <= types.length ? types[index - 1] : Types.OTHER;
  }

  static void forget(final PreparedStatement statement) {
    ENTRIES.remove(statement);
  }

  private static void checkInterrupted() throws SQLException {
    if (Thread.currentThread().isInterrupted()) {
      throw new SQLException("Interrupted before resolving bind parameter types");
    }
  }

  private static final class StatementTypes {
    private volatile Description description;

    private int[] get(final PreparedStatement statement, final Resolver resolver)
        throws SQLException {
      final var cached = description;
      if (cached != null && cached.resolver().refersTo(resolver)) {
        return cached.types();
      }
      // An already interrupted caller should not wait for an unresolved description.
      checkInterrupted();
      // Resolve outside the map's update operation so other statements do not wait on JDBC.
      synchronized (this) {
        // A statement normally has one binding policy. If it changes, replace the description
        // rather than keeping multiple descriptions alive for the same statement.
        if (description == null || !description.resolver().refersTo(resolver)) {
          checkInterrupted();
          description =
              new Description(new WeakReference<>(resolver), resolver.describe(statement));
        }
        return description.types();
      }
    }
  }

  // Even a resolver that captures the statement or connection must not keep the key alive.
  private record Description(WeakReference<Resolver> resolver, int[] types) {}
}
