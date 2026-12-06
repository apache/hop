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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.LoggerBuilder;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import java.time.Instant;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.HopLoggingEvent;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LogMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Correlation, skip and bounded-body behavior of the Hop → OTel log bridge. */
class OtelLogBridgeTest {

  private OtelRuntime runtime;
  private OtelLogBridge bridge;
  private LoggerProvider loggerProvider;
  private LoggerBuilder loggerBuilder;
  private Logger logger;
  private LogRecordBuilder builder;

  @BeforeAll
  static void initLogStore() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() {
    runtime = mock(OtelRuntime.class);
    bridge = new OtelLogBridge(runtime);

    loggerProvider = mock(LoggerProvider.class);
    loggerBuilder = mock(LoggerBuilder.class);
    logger = mock(Logger.class);
    builder = mock(LogRecordBuilder.class);

    when(loggerProvider.loggerBuilder(OtelLogBridge.LOGGER_NAME)).thenReturn(loggerBuilder);
    when(loggerBuilder.build()).thenReturn(logger);
    when(logger.logRecordBuilder()).thenReturn(builder);

    when(builder.setTimestamp(any(Instant.class))).thenReturn(builder);
    when(builder.setSeverity(any(Severity.class))).thenReturn(builder);
    when(builder.setSeverityText(anyString())).thenReturn(builder);
    when(builder.setContext(any(Context.class))).thenReturn(builder);
    when(builder.setBody(anyString())).thenReturn(builder);
    when(builder.setAttribute(anyString(), anyString())).thenReturn(builder);
  }

  @Test
  void registerAndUnregisterGateIdempotently() {
    bridge.register();
    assertTrue(bridge.isRegistered());
    bridge.register();
    bridge.unregister();
    assertFalse(bridge.isRegistered());
    bridge.unregister();
    assertFalse(bridge.isRegistered());
  }

  @Test
  void unknownChannelIsSkipped() {
    bridge.register();
    when(runtime.findActiveSpan("ghost")).thenReturn(null);
    LogMessage message = new LogMessage("hello", "ghost", LogLevel.BASIC);
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.BASIC));
    assertEquals(0, bridge.droppedCount());
    verify(logger, never()).logRecordBuilder();
  }

  @Test
  void rowLevelNeverExports() {
    bridge.register();
    OtelConsumerSupport.ActiveSpan holder = holder();
    when(runtime.findActiveSpan("chan")).thenReturn(holder);
    LogMessage message = new LogMessage("row", "chan", LogLevel.ROWLEVEL);
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.ROWLEVEL));
    assertEquals(0, bridge.droppedCount());
    verify(logger, never()).logRecordBuilder();
  }

  @Test
  void freeTextEventIsSkipped() {
    bridge.register();
    OtelConsumerSupport.ActiveSpan holder = holder();
    when(runtime.findActiveSpan("chan")).thenReturn(holder);
    // A raw string message (no channel) must not be exported.
    HopLoggingEvent event =
        new HopLoggingEvent("free text", System.currentTimeMillis(), LogLevel.BASIC);
    bridge.eventAdded(event);
    assertEquals(0, bridge.droppedCount());
    verify(logger, never()).logRecordBuilder();
  }

  @Test
  void correlatedEventBuildsAndEmits() {
    bridge.register();
    OtelConsumerSupport.ActiveSpan holder = holder();
    when(runtime.findActiveSpan("chan")).thenReturn(holder);
    LogMessage message = new LogMessage("hello hop", "chan", LogLevel.BASIC);
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.BASIC));
    assertEquals(0, bridge.droppedCount());
    verify(builder).emit();
    verify(builder).setBody(message.getMessage());
    verify(builder).setAttribute("hop.log.channel", "chan");
  }

  @Test
  void throwableAddsBoundedErrorClass() {
    bridge.register();
    OtelConsumerSupport.ActiveSpan holder = holder();
    when(runtime.findActiveSpan("chan")).thenReturn(holder);
    LogMessage message = new LogMessage("boom", "chan", LogLevel.ERROR);
    message.setThrowable(new IllegalStateException("secret details"));
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.ERROR));
    assertEquals(0, bridge.droppedCount());
    verify(builder).setAttribute("hop.log.error.class", IllegalStateException.class.getName());
  }

  @Test
  void unregisteredBridgeDoesNothing() {
    // Not registered: even a correlated event must be ignored.
    LogMessage message = new LogMessage("hello", "chan", LogLevel.BASIC);
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.BASIC));
    verify(logger, never()).logRecordBuilder();
  }

  private OtelConsumerSupport.ActiveSpan holder() {
    OpenTelemetry otel = mock(OpenTelemetry.class);
    when(otel.getLogsBridge()).thenReturn(loggerProvider);
    OtelSdkRegistry.SdkLease lease = mock(OtelSdkRegistry.SdkLease.class);
    when(lease.getOpenTelemetry()).thenReturn(otel);
    when(lease.isLogsEnabled()).thenReturn(true);
    return new OtelConsumerSupport.ActiveSpan(Span.getInvalid(), lease, false);
  }

  @AfterEach
  void unregister() {
    bridge.unregister();
  }

  @Test
  void exportsMessageButNotThrowableDetails() {
    bridge.register();
    final var active = holder();
    when(runtime.findActiveSpan("chan")).thenReturn(active);
    final var message =
        new LogMessage("SELECT secret FROM users; row=private-value", "chan", LogLevel.BASIC);
    message.setThrowable(new IllegalStateException("password=private-value"));
    bridge.eventAdded(new HopLoggingEvent(message, System.currentTimeMillis(), LogLevel.BASIC));
    verify(builder).setBody(message.getMessage());
    verify(builder, never()).setBody("password=private-value");
    verify(builder).setAttribute("hop.log.error.class", IllegalStateException.class.getName());
    verify(builder).emit();
  }

  @Test
  void standaloneRunnerExportsStartupAndUncorrelatedEventsOnlyForItsLifetime() {
    final var cli = holder().lease;
    final var startup =
        new HopLoggingEvent(
            new LogMessage("regional settings", "general", LogLevel.BASIC), 1, LogLevel.BASIC);
    HopLogStore.getAppender().doAppend(startup);
    bridge.startCli(cli);
    bridge.eventAdded(
        new HopLoggingEvent(
            new LogMessage("starting pipeline", "hop-run", LogLevel.BASIC), 2, LogLevel.BASIC));
    bridge.stopCli(cli);
    bridge.eventAdded(
        new HopLoggingEvent(
            new LogMessage("another host", "general", LogLevel.BASIC), 3, LogLevel.BASIC));
    verify(builder).setBody("regional settings");
    verify(builder).setBody("starting pipeline");
    verify(builder, never()).setBody("another host");
  }

  @Test
  void anotherRunsEnabledLogBridgeDoesNotEnableLogsForThisLease() {
    bridge.register();
    final var holder = holder();
    when(holder.lease.isLogsEnabled()).thenReturn(false);
    when(runtime.findActiveSpan("chan")).thenReturn(holder);
    bridge.eventAdded(
        new HopLoggingEvent(
            new LogMessage("hello", "chan", LogLevel.BASIC),
            System.currentTimeMillis(),
            LogLevel.BASIC));
    verify(logger, never()).logRecordBuilder();
  }
}
