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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.spi.ConfigProperties;
import io.opentelemetry.sdk.autoconfigure.spi.traces.ConfigurableSpanExporterProvider;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.variables.DescribedVariable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Exercises real native autoconfiguration with a deterministic, local-only test exporter. */
public class OtelSdkRegistryTest {

  private static final List<RecordingExporter> EXPORTERS = new CopyOnWriteArrayList<>();
  private static volatile CountDownLatch creationEntered;
  private static volatile CountDownLatch allowCreation;

  private static Map<String, String> enabled(final String serviceName) {
    return Map.of(
        "otel.sdk.disabled", "false",
        "otel.traces.exporter", "hop-test",
        "otel.metrics.exporter", "none",
        "otel.logs.exporter", "none",
        "otel.service.name", serviceName);
  }

  @Test
  void identicalOverridesShareSdkButNotLeaseHandles() {
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader());
        final var first = registry.acquire(enabled("shared"));
        final var second = registry.acquire(enabled("shared"))) {
      assertNotSame(first, second);
      assertSame(first.getOpenTelemetry(), second.getOpenTelemetry());
      assertTrue(first.isTracesEnabled());
      assertFalse(first.isMetricsEnabled());
      assertFalse(first.isLogsEnabled());
      assertEquals(1, registry.sdkCount());
    }
  }

  @Test
  void distinctOverridesUseDistinctSdks() {
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader());
        final var first = registry.acquire(enabled("alpha"));
        final var second = registry.acquire(enabled("beta"))) {
      assertNotSame(first.getOpenTelemetry(), second.getOpenTelemetry());
      assertEquals(2, registry.sdkCount());
    }
  }

  @Test
  void doubleClosingOneLeaseDoesNotReleaseAnotherHoldersSdk() {
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader())) {
      final var first = registry.acquire(enabled("shared"));
      final var second = registry.acquire(enabled("shared"));
      final var exporter = EXPORTERS.getLast();
      first.close();
      first.close();
      assertEquals(0, exporter.shutdowns.get());
      final var span = second.getOpenTelemetry().getTracer("test").spanBuilder("alive").startSpan();
      assertTrue(span.isRecording());
      span.end();
      second.close();
      try (final var third = registry.acquire(enabled("shared"))) {
        assertNotSame(second.getOpenTelemetry(), third.getOpenTelemetry());
      }
      registry.close();
      assertEquals(1, exporter.shutdowns.get());
    }
  }

  @Test
  void registryCloseShutsDownOutstandingSharedSdkExactlyOnce() {
    final var registry = new OtelSdkRegistry(getClass().getClassLoader());
    final var first = registry.acquire(enabled("shared"));
    final var second = registry.acquire(enabled("shared"));
    final var exporter = EXPORTERS.getLast();
    registry.close();
    assertEquals(1, exporter.shutdowns.get());
    assertFalse(
        second
            .getOpenTelemetry()
            .getTracer("test")
            .spanBuilder("closed")
            .startSpan()
            .isRecording());
    first.close();
    second.close();
    registry.close();
    assertEquals(1, exporter.shutdowns.get());
    assertNull(registry.acquire(enabled("later")));
  }

  @Test
  void disabledDefaultCreatesNoExporterPipelines() {
    final var before = EXPORTERS.size();
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader())) {
      assertNull(registry.acquire(Map.of("otel.traces.exporter", "hop-test")));
      assertEquals(before, EXPORTERS.size());
    }
  }

  @Test
  void unsupportedPropagatorDoesNotEnableTelemetryOrFailTheRun() {
    final var settings =
        Map.of(
            "otel.propagators", "tracecontext,baggage,b3",
            "otel.exporter.otlp.endpoint", "http://127.0.0.1:1",
            "otel.traces.exporter", "hop-test");
    final var before = EXPORTERS.size();
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader())) {
      assertNull(registry.acquire(settings));
      assertEquals(before, EXPORTERS.size());
    }
  }

  @Test
  void invalidNativeConfigurationIsSkippedAndWarnsOnceAcrossDefinitions() {
    final var settings = new HashMap<>(enabled("invalid"));
    settings.put("otel.traces.exporter", "none,hop-test");
    final var logger = Logger.getLogger(OtelSdkRegistry.class.getName());
    final var warnings = new AtomicInteger();
    final var handler =
        new Handler() {
          @Override
          public void publish(final LogRecord record) {
            if (record.getLevel() == Level.WARNING) {
              warnings.incrementAndGet();
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    logger.addHandler(handler);
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader())) {
      assertNull(registry.acquire(settings, new OtelSdkRegistry.Definition("pipeline", "First")));
      assertNull(registry.acquire(settings, new OtelSdkRegistry.Definition("workflow", "Second")));
      assertNull(registry.acquire(settings));
      assertEquals(1, warnings.get());
      assertEquals(0, registry.sdkCount());
      settings.put("otel.traces.exporter", "hop-test");
      try (final var corrected = registry.acquire(settings)) {
        assertTrue(corrected.isTracesEnabled());
      }
    } finally {
      logger.removeHandler(handler);
    }
  }

  @Test
  void definitionNamesAreBoundedAcrossSequentialLeases() {
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader())) {
      for (int i = 0; i < 64; i++) {
        final var name = "Definition " + i;
        assertEquals(name, exportedDefinitionName(registry, name));
      }
      assertNull(exportedDefinitionName(registry, "Overflow"));
      assertEquals("Definition 0", exportedDefinitionName(registry, "Definition 0"));
    }
  }

  private static String exportedDefinitionName(final OtelSdkRegistry registry, final String name) {
    try (final var lease =
        registry.acquire(
            enabled("definition-test"), new OtelSdkRegistry.Definition("pipeline", name))) {
      final var sdk = (OpenTelemetrySdk) lease.getOpenTelemetry();
      sdk.getTracer("test").spanBuilder("definition").startSpan().end();
      sdk.getSdkTracerProvider().forceFlush().join(5, TimeUnit.SECONDS);
    }
    return EXPORTERS
        .getLast()
        .spans
        .getFirst()
        .getResource()
        .getAttribute(AttributeKey.stringKey("hop.pipeline.name"));
  }

  @Test
  void nativeProcessPrecedenceAndExplicitRunOverrides() throws Exception {
    assertProcessServiceName(false, false, "environment");
    assertProcessServiceName(true, false, "process");
    assertProcessServiceName(true, true, "run");
  }

  private static void assertProcessServiceName(
      final boolean systemOverride, final boolean runOverride, final String expected)
      throws Exception {
    final var command = new ArrayList<String>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    if (systemOverride) {
      command.add("-Dotel.service.name=process");
      // A run-level false must also beat native process disablement.
      command.add("-Dotel.sdk.disabled=true");
    }
    command.add("-cp");
    command.add(
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
    command.add(OtelSdkRegistryTest.class.getName());
    command.add(Boolean.toString(runOverride));
    final var processBuilder = new ProcessBuilder(command).redirectErrorStream(true);
    processBuilder.environment().keySet().removeIf(name -> name.startsWith("OTEL_"));
    processBuilder.environment().put("OTEL_SERVICE_NAME", "environment");
    final var process = processBuilder.start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "configuration subprocess timed out");
      final var output =
          new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      assertEquals(0, process.exitValue(), output);
      assertTrue(output.contains("SERVICE=" + expected), output);
    } finally {
      process.destroyForcibly();
    }
  }

  /** Fresh-process probe avoids changing the test JVM's environment or global OTel state. */
  public static void main(final String[] args) {
    final var settings = new HashMap<>(enabled("run"));
    if (!Boolean.parseBoolean(args[0])) {
      settings.remove("otel.service.name");
    }
    try (final var registry = new OtelSdkRegistry(OtelSdkRegistryTest.class.getClassLoader());
        final var lease = registry.acquire(settings)) {
      lease.getOpenTelemetry().getTracer("test").spanBuilder("configuration").startSpan().end();
      ((OpenTelemetrySdk) lease.getOpenTelemetry())
          .getSdkTracerProvider()
          .forceFlush()
          .join(5, TimeUnit.SECONDS);
      final var resource = EXPORTERS.getLast().spans.getFirst().getResource();
      assertEquals(1L, resource.getAttribute(AttributeKey.longKey("hop.telemetry.schema.version")));
      System.out.println(
          "SERVICE=" + resource.getAttribute(AttributeKey.stringKey("service.name")));
    }
  }

  @Test
  void acquisitionCannotPublishAnSdkAfterRegistryClose() throws Exception {
    creationEntered = new CountDownLatch(1);
    allowCreation = new CountDownLatch(1);
    final var registry = new OtelSdkRegistry(getClass().getClassLoader());
    try (final var executor = Executors.newFixedThreadPool(2)) {
      final var acquisition = executor.submit(() -> registry.acquire(enabled("race")));
      assertTrue(creationEntered.await(5, TimeUnit.SECONDS));
      final var closing = executor.submit(registry::close);
      allowCreation.countDown();
      final var lease = acquisition.get(5, TimeUnit.SECONDS);
      closing.get(5, TimeUnit.SECONDS);
      assertEquals(1, EXPORTERS.getLast().shutdowns.get());
      assertNull(registry.acquire(enabled("after")));
      lease.close();
    } finally {
      allowCreation.countDown();
      registry.close();
      creationEntered = null;
      allowCreation = null;
    }
  }

  @Test
  void lastReleaseDoesNotWaitForStalledExporterAndPreservesCallerClassLoader() throws Exception {
    final var original = Thread.currentThread().getContextClassLoader();
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader());
        final var executor = Executors.newSingleThreadExecutor()) {
      final var lease = registry.acquire(enabled("async-shutdown"));
      assertSame(original, Thread.currentThread().getContextClassLoader());
      final var exporter = EXPORTERS.getLast();
      exporter.shutdownResult = new CompletableResultCode();
      final var closing =
          executor.submit(
              () -> {
                final var before = Thread.currentThread().getContextClassLoader();
                lease.close();
                assertSame(before, Thread.currentThread().getContextClassLoader());
              });
      try {
        assertTrue(exporter.shutdownEntered.await(5, TimeUnit.SECONDS));
        closing.get(5, TimeUnit.SECONDS);
        try (final var replacement = registry.acquire(enabled("async-shutdown"))) {
          assertNotSame(lease.getOpenTelemetry(), replacement.getOpenTelemetry());
        }
      } finally {
        exporter.shutdownResult.succeed();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void registryCloseHonorsHopShutdownTimeout(final boolean jvmOverride) throws Exception {
    final var key = "HOP_OTEL_SHUTDOWN_TIMEOUT_MILLIS";
    final var previous = System.clearProperty(key);
    final var variables = HopConfig.getInstance().getDescribedVariables();
    final var original = new ArrayList<>(variables);
    variables.removeIf(variable -> key.equals(variable.getName()));
    variables.add(new DescribedVariable(key, jvmOverride ? "10000" : "50", ""));
    if (jvmOverride) {
      System.setProperty(key, "50");
    }
    try (final var registry = new OtelSdkRegistry(getClass().getClassLoader());
        final var executor = Executors.newSingleThreadExecutor();
        final var lease = registry.acquire(enabled("shutdown-timeout"))) {
      final var exporter = EXPORTERS.getLast();
      exporter.shutdownResult = new CompletableResultCode();
      try {
        executor.submit(registry::close).get(5, TimeUnit.SECONDS);
        assertTrue(exporter.shutdownEntered.await(5, TimeUnit.SECONDS));
        assertFalse(exporter.shutdownResult.isDone(), "Exporter must still be stalled");
      } finally {
        exporter.shutdownResult.succeed();
      }
    } finally {
      variables.clear();
      variables.addAll(original);
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  /** A real autoconfigure SPI: no exporter or SDK is mocked. */
  public static final class ExporterProvider implements ConfigurableSpanExporterProvider {
    @Override
    public SpanExporter createExporter(final ConfigProperties properties) {
      if (creationEntered != null) {
        creationEntered.countDown();
        try {
          if (!allowCreation.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("exporter creation was not released");
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      final var exporter = new RecordingExporter();
      EXPORTERS.add(exporter);
      return exporter;
    }

    @Override
    public String getName() {
      return "hop-test";
    }
  }

  static RecordingExporter latestExporter() {
    return EXPORTERS.getLast();
  }

  static final class RecordingExporter implements SpanExporter {
    private final List<SpanData> spans = new CopyOnWriteArrayList<>();
    private final AtomicInteger shutdowns = new AtomicInteger();
    final CountDownLatch shutdownEntered = new CountDownLatch(1);
    volatile CompletableResultCode shutdownResult = CompletableResultCode.ofSuccess();

    @Override
    public CompletableResultCode export(final Collection<SpanData> batch) {
      spans.addAll(batch);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      shutdowns.incrementAndGet();
      shutdownEntered.countDown();
      return shutdownResult;
    }
  }
}
