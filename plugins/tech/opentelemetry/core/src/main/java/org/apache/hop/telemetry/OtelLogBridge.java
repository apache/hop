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

import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.HopLoggingEvent;
import org.apache.hop.core.logging.IHopLoggingEventListener;
import org.apache.hop.core.logging.ILogMessage;
import org.apache.hop.core.logging.LogLevel;

/** Exports Hop log messages once, with execution correlation when available. */
final class OtelLogBridge implements IHopLoggingEventListener {

  static final String LOGGER_NAME = "org.apache.hop.telemetry.logs";
  static final String LOGGER_VERSION = "2.21.0";

  static final int MAX_CHANNEL_LENGTH = 128;

  private final OtelRuntime runtime;

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private volatile OtelSdkRegistry.SdkLease cliLease;

  private final AtomicBoolean registered = new AtomicBoolean();
  private final AtomicLong droppedCount = new AtomicLong();

  private final ThreadLocal<Boolean> exporting = ThreadLocal.withInitial(() -> Boolean.FALSE);

  OtelLogBridge(OtelRuntime runtime) {
    this.runtime = Objects.requireNonNull(runtime, "runtime");
  }

  /** Registers the listener on Hop's central log buffer. Idempotent. */
  void register() {
    if (registered.compareAndSet(false, true)) {
      HopLogStore.getAppender().addLoggingEventListener(this);
    }
  }

  /** Removes the listener. Idempotent; safe to call multiple times. */
  void unregister() {
    cliLease = null;
    if (registered.compareAndSet(true, false)) {
      HopLogStore.getAppender().removeLoggingEventListener(this);
    }
  }

  void startCli(final OtelSdkRegistry.SdkLease lease) {
    cliLease = lease;
    if (registered.compareAndSet(false, true)) {
      HopLogStore.getAppender().subscribeWithHistory(this).forEach(this::eventAdded);
    }
  }

  void stopCli(final OtelSdkRegistry.SdkLease lease) {
    if (cliLease == lease) {
      cliLease = null;
    }
  }

  long droppedCount() {
    return droppedCount.get();
  }

  boolean isRegistered() {
    return registered.get();
  }

  @Override
  public void eventAdded(HopLoggingEvent event) {
    if (event == null || !registered.get() || exporting.get()) {
      return;
    }
    if (!(event.getMessage() instanceof ILogMessage message)) {
      // Free-text events (no channel) are not correlated and are skipped; they would be a
      // second unbounded export path.
      return;
    }
    if (message.getLevel() == null || message.getLevel() == LogLevel.ROWLEVEL) {
      // Row-level logging is debug noise at best and an automatic row-export at worst.
      return;
    }
    final var holder = runtime.findActiveSpan(message.getLogChannelId());
    final var lease = holder != null && holder.lease.isLogsEnabled() ? holder.lease : cliLease;
    if (lease == null) {
      return;
    }
    try {
      exporting.set(Boolean.TRUE);
      final Context correlation =
          holder != null && Span.fromContext(holder.context).getSpanContext().isValid()
              ? holder.context
              : cliLease == null
                  ? Context.root()
                  : Objects.requireNonNullElse(runtime.cliLogContext(), Context.root());
      LogRecordBuilder builder =
          lease
              .getOpenTelemetry()
              .getLogsBridge()
              .loggerBuilder(LOGGER_NAME)
              .build()
              .logRecordBuilder()
              .setTimestamp(java.time.Instant.ofEpochMilli(event.getTimeStamp()))
              .setSeverity(severity(message.getLevel()))
              .setSeverityText(message.getLevel().name())
              .setContext(correlation)
              .setBody(message.getMessage());
      String channelId = message.getLogChannelId();
      if (channelId != null && channelId.length() <= MAX_CHANNEL_LENGTH) {
        builder.setAttribute("hop.log.channel", channelId);
      }
      Throwable throwable = message.getThrowable();
      if (throwable != null) {
        // Bounded exception class only; never the stack trace or message.
        builder.setAttribute("hop.log.error.class", throwable.getClass().getName());
      }
      builder.emit();
    } catch (RuntimeException re) {
      // A failing bridge must never break Hop logging; count and continue.
      droppedCount.incrementAndGet();
    } finally {
      exporting.remove();
    }
  }

  private static Severity severity(LogLevel level) {
    switch (level) {
      case ERROR:
        return Severity.ERROR;
      case DETAILED:
        return Severity.DEBUG;
      case DEBUG:
      case ROWLEVEL:
        return Severity.DEBUG;
      case MINIMAL:
      case BASIC:
      default:
        return Severity.INFO;
    }
  }
}
