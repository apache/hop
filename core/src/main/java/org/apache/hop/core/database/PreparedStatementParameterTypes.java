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
import lombok.Getter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.metadata.api.HopMetadataProperty;

/** A connection's setting for caching JDBC bind types, not metadata objects or Hop row layouts. */
@GuiPlugin(id = "GUI-PreparedStatementParameterTypes")
public final class PreparedStatementParameterTypes {
  public static final String GUI_PARENT_ID = "DatabaseMeta-JdbcBinding";

  // The cache follows the statement lifecycle, not the dialect instance used to close it.
  private static final StatementCache CACHE = new StatementCache();

  @Getter
  @HopMetadataProperty(defaultBoolean = true)
  @GuiWidgetElement(
      id = "cacheEnabled",
      order = "01",
      label = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.label.CacheParameterTypes",
      toolTip = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.tooltip.CacheParameterTypes",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.group.ParameterTypes")
  private boolean cacheEnabled = true;

  // Each enabled period gets a new identity, even if nothing was bound while disabled.
  // A lookup takes one snapshot of this policy.
  private volatile Object cacheGeneration = new Object();

  public void setCacheEnabled(final boolean enabled) {
    if (cacheEnabled != enabled) {
      cacheEnabled = enabled;
      cacheGeneration = enabled ? new Object() : null;
    }
  }

  @FunctionalInterface
  public interface Resolver {
    /**
     * Returns the JDBC types in parameter order, or an empty array if unknown. The cache takes
     * ownership of the array. Exceptions leave the statement unresolved and can be retried.
     */
    int[] describe(PreparedStatement statement) throws SQLException;
  }

  int get(final PreparedStatement statement, final int index, final Resolver resolver)
      throws SQLException {
    final var generation = cacheGeneration;
    if (generation == null) {
      return resolveUncached(statement, index, resolver);
    }
    return typeAt(CACHE.get(statement, generation, resolver), index);
  }

  static int resolveUncached(
      final PreparedStatement statement, final int index, final Resolver resolver)
      throws SQLException {
    checkInterrupted();
    return typeAt(resolver.describe(statement), index);
  }

  static void forget(final PreparedStatement statement) {
    CACHE.forget(statement);
  }

  private static int typeAt(final int[] types, final int index) {
    return index >= 1 && index <= types.length ? types[index - 1] : Types.OTHER;
  }

  private static void checkInterrupted() throws SQLException {
    if (Thread.currentThread().isInterrupted()) {
      throw new SQLException("Interrupted before resolving bind parameter types");
    }
  }

  private static final class StatementCache {
    // Hop evicts at close. Weak identity keys cover statements closed outside Hop's lifecycle.
    private final ConcurrentMap<PreparedStatement, StatementTypes> entries =
        new MapMaker().weakKeys().makeMap();

    private int[] get(
        final PreparedStatement statement, final Object generation, final Resolver resolver)
        throws SQLException {
      var entry = entries.get(statement);
      if (entry == null) {
        entry = entries.computeIfAbsent(statement, key -> new StatementTypes());
      }
      return entry.get(statement, generation, resolver);
    }

    private void forget(final PreparedStatement statement) {
      entries.remove(statement);
    }
  }

  private static final class StatementTypes {
    private volatile Description description;

    private int[] get(
        final PreparedStatement statement, final Object generation, final Resolver resolver)
        throws SQLException {
      final var cached = description;
      if (cached != null && cached.matches(generation, resolver)) {
        return cached.types();
      }
      // An already interrupted caller should not wait for an unresolved description.
      checkInterrupted();
      // Resolve outside the map's update operation so other statements do not wait on JDBC.
      synchronized (this) {
        // A statement normally has one binding policy. If it changes, replace the description
        // rather than keeping multiple descriptions alive for the same statement.
        if (description == null || !description.matches(generation, resolver)) {
          checkInterrupted();
          description =
              new Description(
                  generation, new WeakReference<>(resolver), resolver.describe(statement));
        }
        return description.types();
      }
    }
  }

  // Even a resolver that captures the statement or connection must not keep the key alive.
  private record Description(Object generation, WeakReference<Resolver> resolver, int[] types) {
    private boolean matches(final Object generation, final Resolver resolver) {
      return this.generation == generation && this.resolver.refersTo(resolver);
    }
  }
}
