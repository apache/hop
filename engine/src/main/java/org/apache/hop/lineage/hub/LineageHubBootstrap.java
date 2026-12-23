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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.LineageVariables;

/** Global lineage settings and lifecycle operations that do not create the hub. */
public final class LineageHubBootstrap {

  private LineageHubBootstrap() {}

  private static volatile Boolean enabled;

  /**
   * Whether the engine-wide variable-configured sinks are enabled. A run can still select
   * metadata-defined sinks independently of this setting.
   */
  public static boolean isEnabled() {
    final var current = enabled;
    if (current != null) {
      return current;
    }
    synchronized (LineageHubBootstrap.class) {
      if (enabled == null) {
        enabled = enabledIn(LineageVariables.engineVariables());
      }
      return enabled;
    }
  }

  static boolean enabledIn(final IVariables variables) {
    return "Y".equalsIgnoreCase(variables.getVariable(LineageVariables.HOP_LINEAGE_ENABLED, "N"));
  }

  static void invalidate() {
    enabled = null;
  }

  /** Refresh the configuration after Hop has registered its plugins and variables. */
  public static void environmentReady() {
    final var hub = LineageHub.getInstanceIfPresent();
    if (hub == null) {
      LineageConfiguration.invalidate();
    } else {
      hub.environmentReady();
    }
  }

  /** Drain and stop the hub if it exists, and invalidate cached engine settings either way. */
  public static void shutdownIfPresent() {
    final var hub = LineageHub.getInstanceIfPresent();
    if (hub == null) {
      LineageConfiguration.invalidate();
    } else {
      hub.shutdown();
    }
  }

  /** Flush an existing hub, including runs with metadata-defined sinks. */
  public static void flushIfPresent() {
    final var hub = LineageHub.getInstanceIfPresent();
    if (hub != null) {
      hub.flushQuietly();
    }
  }

  /** Ask the hub's JVM exit hook to wait for this run, even if the hub does not exist yet. */
  public static void holdShutdownOnExit(final CountDownLatch until) {
    exitHolds().add(until);
  }

  /**
   * Remove a hold once its run is over, without creating the hub. Count down the latch first so an
   * exit hook already waiting on it can proceed.
   */
  public static void releaseShutdownOnExit(final CountDownLatch until) {
    exitHolds().remove(until);
  }

  // The singleton shares this set, so early holds need not be copied at creation time and a
  // concurrent release cannot be lost. Isolated hubs use their own sets.
  static Set<CountDownLatch> exitHolds() {
    return ExitHolds.HOLDS;
  }

  private static final class ExitHolds {
    private static final Set<CountDownLatch> HOLDS = ConcurrentHashMap.newKeySet();
  }
}
