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

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.lifecycle.HopLifecycle;

/** Execution records shared by lifecycle consumers, independently of thread-context scopes. */
final class OtelConsumerSupport {

  private OtelConsumerSupport() {}

  static final String TRACER_NAME = "org.apache.hop.telemetry";
  static final String TRACER_VERSION = "2.21.0";

  /** In-flight span + its SDK lease, closed together at the terminal boundary. */
  static final class ActiveSpan {
    final Span span;
    final HopLifecycle.Owner owner;
    final OtelSdkRegistry.SdkLease lease;
    final Context context;
    final long startNanos;
    final boolean metricsOn;
    final OtelMetrics metrics;
    private final AtomicBoolean closed = new AtomicBoolean();

    ActiveSpan(Span span, OtelSdkRegistry.SdkLease lease, boolean metricsOn) {
      this(span, lease, metricsOn, null);
    }

    ActiveSpan(
        Span span, OtelSdkRegistry.SdkLease lease, boolean metricsOn, HopLifecycle.Owner owner) {
      this.owner = owner;
      this.span = span;
      this.lease = lease;
      this.context = span.storeInContext(Context.root());
      this.startNanos = System.nanoTime();
      this.metricsOn = metricsOn;
      this.metrics =
          metricsOn
              ? new OtelMetrics(lease.getOpenTelemetry().getMeter(OtelMetrics.METER_NAME))
              : null;
    }

    void close() {
      if (closed.compareAndSet(false, true)) {
        try {
          span.end();
        } finally {
          lease.close();
        }
      }
    }
  }

  static Tracer tracer(OtelSdkRegistry.SdkLease lease) {
    return lease.getOpenTelemetry().getTracer(TRACER_NAME, TRACER_VERSION);
  }
}
