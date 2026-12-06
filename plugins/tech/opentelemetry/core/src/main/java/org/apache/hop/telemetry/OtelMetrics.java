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

package org.apache.hop.telemetry;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import java.util.Objects;
import java.util.Set;

/**
 * Hop execution metrics published through the OpenTelemetry SDK. All instruments are lazily bound
 * to the SDK's {@link Meter} on first use and carry only bounded dimensions (execution kind,
 * outcome and row kind). No execution ids, custom metadata, paths, targets or arbitrary names
 * become dimensions.
 */
final class OtelMetrics {

  static final String METER_NAME = "org.apache.hop.telemetry";
  static final String METER_VERSION = "2.21.0";

  static final String EXECUTION_STARTED = "hop.execution.started";
  static final String EXECUTION_COMPLETED = "hop.execution.completed";
  static final String EXECUTION_DURATION = "hop.execution.duration";
  static final String EXECUTION_ROWS = "hop.execution.rows";
  static final String TELEMETRY_DROPPED = "hop.telemetry.dropped";

  static final String DIM_KIND = "hop.execution.kind";
  static final String DIM_OUTCOME = "hop.execution.outcome";
  static final String DIM_ROW_KIND = "hop.execution.row.kind";
  static final String DIM_SIGNAL = "hop.telemetry.signal";
  static final String DIM_REASON = "hop.telemetry.reason";

  private static final Set<String> KINDS = Set.of("pipeline", "workflow", "transform", "action");
  private static final Set<String> OUTCOMES = Set.of("success", "failure", "cancelled");
  private static final Set<String> ROW_KINDS = Set.of("read", "written");
  private static final Set<String> SIGNALS = Set.of("traces", "metrics", "logs");
  private static final Set<String> REASONS =
      Set.of("exporter-outage", "invalid-attribute", "missing-ancestry");

  private final Meter meter;
  private volatile LongCounter started;
  private volatile LongCounter completed;
  private volatile DoubleHistogram duration;
  private volatile LongCounter rows;
  private volatile LongCounter dropped;

  OtelMetrics(Meter meter) {
    this.meter = Objects.requireNonNull(meter, "meter");
  }

  private LongCounter started() {
    LongCounter c = started;
    if (c == null) {
      synchronized (this) {
        c = started;
        if (c == null) {
          c = meter.counterBuilder(EXECUTION_STARTED).setUnit("{execution}").build();
          started = c;
        }
      }
    }
    return c;
  }

  private LongCounter completed() {
    LongCounter c = completed;
    if (c == null) {
      synchronized (this) {
        c = completed;
        if (c == null) {
          c = meter.counterBuilder(EXECUTION_COMPLETED).setUnit("{execution}").build();
          completed = c;
        }
      }
    }
    return c;
  }

  private DoubleHistogram duration() {
    DoubleHistogram h = duration;
    if (h == null) {
      synchronized (this) {
        h = duration;
        if (h == null) {
          h = meter.histogramBuilder(EXECUTION_DURATION).setUnit("s").build();
          duration = h;
        }
      }
    }
    return h;
  }

  private LongCounter rows() {
    LongCounter c = rows;
    if (c == null) {
      synchronized (this) {
        c = rows;
        if (c == null) {
          c = meter.counterBuilder(EXECUTION_ROWS).setUnit("{row}").build();
          rows = c;
        }
      }
    }
    return c;
  }

  private LongCounter dropped() {
    LongCounter c = dropped;
    if (c == null) {
      synchronized (this) {
        c = dropped;
        if (c == null) {
          c = meter.counterBuilder(TELEMETRY_DROPPED).setUnit("{item}").build();
          dropped = c;
        }
      }
    }
    return c;
  }

  /** Records one started execution with the bounded kind dimension. */
  void recordStarted(String kind) {
    started().add(1, Attributes.of(AttributeKey.stringKey(DIM_KIND), bounded(KINDS, kind)));
  }

  /** Records one completed execution with bounded kind and outcome dimensions. */
  void recordCompleted(String kind, String outcome) {
    Attributes attrs =
        Attributes.of(
            AttributeKey.stringKey(DIM_KIND), bounded(KINDS, kind),
            AttributeKey.stringKey(DIM_OUTCOME), bounded(OUTCOMES, outcome));
    completed().add(1, attrs);
  }

  /** Records the observed duration in seconds with bounded kind and outcome dimensions. */
  void recordDurationSeconds(String kind, String outcome, double seconds) {
    if (!Double.isFinite(seconds) || seconds < 0) {
      return;
    }
    Attributes attrs =
        Attributes.of(
            AttributeKey.stringKey(DIM_KIND), bounded(KINDS, kind),
            AttributeKey.stringKey(DIM_OUTCOME), bounded(OUTCOMES, outcome));
    duration().record(seconds, attrs);
  }

  /** Records rows only for genuinely row-semantic observations; never physical I/O counts. */
  void recordRows(String kind, String rowKind, long count) {
    if (count < 0) {
      return;
    }
    rows()
        .add(
            count,
            Attributes.of(
                AttributeKey.stringKey(DIM_KIND), bounded(KINDS, kind),
                AttributeKey.stringKey(DIM_ROW_KIND), bounded(ROW_KINDS, rowKind)));
  }

  /** Bounded diagnostics counter for dropped telemetry; finite signal/reason codes. */
  void recordDropped(String signal, String reason) {
    Attributes attrs =
        Attributes.of(
            AttributeKey.stringKey(DIM_SIGNAL), bounded(SIGNALS, signal),
            AttributeKey.stringKey(DIM_REASON), bounded(REASONS, reason));
    dropped().add(1, attrs);
  }

  private static String bounded(final Set<String> allowed, final String value) {
    return value != null && allowed.contains(value) ? value : "unknown";
  }
}
