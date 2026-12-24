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

package org.apache.hop.lineage.hub;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.LineageVariables;

/** Effective lineage hub settings resolved from Hop variables. */
@Getter
public final class LineageConfiguration {

  /** Memoized result of {@link #resolve()}; see that method for why. */
  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private static volatile LineageConfiguration cached;

  private final boolean enabled;
  private final int queueCapacity;
  private final int batchMax;
  private final long batchLingerMs;

  /**
   * Empty means all discovered sinks are eligible; otherwise only ids in this set
   * (case-insensitive) are loaded.
   */
  private final Set<String> sinkIds;

  private LineageConfiguration(
      boolean enabled, int queueCapacity, int batchMax, long batchLingerMs, Set<String> sinkIds) {
    this.enabled = enabled;
    this.queueCapacity = queueCapacity;
    this.batchMax = batchMax;
    this.batchLingerMs = batchLingerMs;
    this.sinkIds = sinkIds;
  }

  /** Builds a fixed configuration for unit tests without reading Hop variables. */
  public static LineageConfiguration forTesting(
      boolean enabled, int queueCapacity, int batchMax, long batchLingerMs, Set<String> sinkIds) {
    return new LineageConfiguration(enabled, queueCapacity, batchMax, batchLingerMs, sinkIds);
  }

  /**
   * The effective configuration, memoized.
   *
   * <p>Resolving is not cheap — {@link LineageVariables#engineVariables()} builds a fresh variable
   * space from every system property and described variable, then overlays the environment — and
   * {@link LineageHub#emit} consults it for <b>every</b> event, including the disabled-by-default
   * fast path. These are ENGINE-scoped settings read once per JVM at startup, so they cannot change
   * under a running engine; caching the resolved value turns that per-event cost into a one-off.
   * {@link #invalidate()} drops the cache when the environment is (re)initialized.
   */
  public static LineageConfiguration resolve() {
    LineageConfiguration current = cached;
    if (current != null) {
      return current;
    }
    synchronized (LineageHubBootstrap.class) {
      if (cached == null) {
        cached = resolve(LineageVariables.engineVariables(), LineageHubBootstrap.isEnabled());
      }
      return cached;
    }
  }

  /** Drops the memoized configuration so the next {@link #resolve()} re-reads the variables. */
  public static void invalidate() {
    synchronized (LineageHubBootstrap.class) {
      cached = null;
      LineageHubBootstrap.invalidate();
    }
  }

  public static LineageConfiguration resolve(IVariables variables) {
    return resolve(variables, LineageHubBootstrap.enabledIn(variables));
  }

  private static LineageConfiguration resolve(final IVariables variables, final boolean enabled) {

    int queueCapacity =
        parsePositiveInt(
            variables.getVariable(LineageVariables.HOP_LINEAGE_QUEUE_CAPACITY, "10000"), 10000);
    int batchMax =
        parsePositiveInt(variables.getVariable(LineageVariables.HOP_LINEAGE_BATCH_MAX, "100"), 100);
    long lingerMs =
        parsePositiveLong(
            variables.getVariable(LineageVariables.HOP_LINEAGE_BATCH_LINGER_MS, "250"), 250L);

    String rawIds = variables.getVariable(LineageVariables.HOP_LINEAGE_SINK_IDS, "");
    Set<String> sinkIds;
    if (Utils.isEmpty(rawIds)) {
      sinkIds = Collections.emptySet();
    } else {
      sinkIds =
          Arrays.stream(rawIds.split(","))
              .map(s -> s.trim().toLowerCase(Locale.ROOT))
              .filter(StringUtils::isNotEmpty)
              .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    return new LineageConfiguration(enabled, queueCapacity, batchMax, lingerMs, sinkIds);
  }

  private static int parsePositiveInt(String raw, int defaultValue) {
    try {
      int v = Integer.parseInt(raw.trim());
      return v > 0 ? v : defaultValue;
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  private static long parsePositiveLong(String raw, long defaultValue) {
    try {
      long v = Long.parseLong(raw.trim());
      return v > 0 ? v : defaultValue;
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }
}
