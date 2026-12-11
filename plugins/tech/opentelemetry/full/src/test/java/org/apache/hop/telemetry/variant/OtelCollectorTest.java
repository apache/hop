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
package org.apache.hop.telemetry.variant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.api.trace.Span;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.ExtensionPointMap;
import org.apache.hop.core.extension.ExtensionPointPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.telemetry.OtelPipelineFinish;
import org.apache.hop.telemetry.OtelPipelineStart;
import org.apache.hop.telemetry.OtelRuntime;
import org.apache.hop.telemetry.OtelTransformFinish;
import org.apache.hop.telemetry.OtelTransformStart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Runs a local Hop pipeline and checks the signals decoded by a real OTLP receiver. */
@Tag("junit5")
@Testcontainers(disabledWithoutDocker = true)
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class OtelCollectorTest {
  private static final String PIPELINE = "collector-pipeline";
  private static final String TRANSFORM = "collector-injector";
  private static final String LOG_MESSAGE = "Hop collector integration log marker";

  @Container
  @SuppressWarnings("resource")
  final GenericContainer<?> collector =
      new GenericContainer<>(
              DockerImageName.parse(
                  "otel/opentelemetry-collector:0.166.0@sha256:5dfb40297a8da893e4e9b6b98d3ddbdd9082f73611170d6381e355e08b235334"))
          .withCopyFileToContainer(
              MountableFile.forClasspathResource("collector.yaml"), "/etc/otelcol/config.yaml")
          .withExposedPorts(4317, 4318)
          .waitingFor(Wait.forLogMessage(".*Everything is ready\\. Begin running.*\\n", 1));

  @BeforeEach
  void registerTelemetryExtensions() throws Exception {
    HopEnvironment.init();
    final var registry = PluginRegistry.getInstance();
    for (final var extension :
        List.of(
            OtelPipelineStart.class,
            OtelPipelineFinish.class,
            OtelTransformStart.class,
            OtelTransformFinish.class)) {
      registry.registerPluginClass(
          extension.getName(), ExtensionPointPluginType.class, ExtensionPoint.class);
    }
    ExtensionPointMap.getInstance().reInitialize();
  }

  @AfterEach
  void resetEnvironment() {
    final var runtime = OtelRuntime.getIfPresent();
    if (runtime != null) {
      runtime.close();
    }
    HopEnvironment.reset();
  }

  @ParameterizedTest
  @CsvSource({"grpc,4317,none", "http/protobuf,4318,gzip"})
  @Timeout(60)
  void exportsPipelineTracesMetricsAndLogs(
      final String protocol, final int port, final String compression) throws Exception {
    final var endpoint =
        new URI("http", null, collector.getHost(), collector.getMappedPort(port), null, null, null);
    final var meta = new PipelineMeta();
    meta.setName(PIPELINE);
    meta.setNameSynchronizedWithFilename(false);
    meta.addTransform(new TransformMeta(TRANSFORM, new InjectorMeta()));
    final var pipeline = new LocalPipelineEngine(meta);
    Map.of(
            "OTEL_SDK_DISABLED", "false",
            "OTEL_TRACES_EXPORTER", "otlp",
            "OTEL_METRICS_EXPORTER", "otlp",
            "OTEL_LOGS_EXPORTER", "otlp",
            "OTEL_SERVICE_NAME", "hop-collector-test",
            "OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.toString(),
            "OTEL_EXPORTER_OTLP_PROTOCOL", protocol,
            "OTEL_EXPORTER_OTLP_COMPRESSION", compression)
        .forEach(
            (name, value) -> {
              pipeline
                  .getPipelineRunConfiguration()
                  .getConfigurationVariables()
                  .add(new DescribedVariable(name, value, ""));
              pipeline.setVariable(name, value);
            });
    pipeline.addExecutionStartedListener(engine -> engine.getLogChannel().logBasic(LOG_MESSAGE));

    try {
      pipeline.prepareExecution();
      try (final var scope = ExecutionContexts.activate(pipeline.getLogChannelId())) {
        assertTrue(Span.current().getSpanContext().isValid(), "Pipeline trace was not started");
      }
      pipeline.startThreads();
      pipeline.waitUntilFinished();
      assertEquals(0, pipeline.getErrors());
      assertTrue(pipeline.getResult().isResult());
    } finally {
      pipeline.cleanup();
    }

    assertCollectorReceived(
        List.of(
            "Name           : pipeline " + PIPELINE,
            "Name           : transform " + TRANSFORM,
            "Name: hop.execution.completed",
            LOG_MESSAGE));
  }

  private void assertCollectorReceived(final List<String> expected) throws InterruptedException {
    final var deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    String output;
    List<String> missing;
    do {
      final var snapshot = collector.getLogs();
      output = snapshot;
      missing = expected.stream().filter(marker -> !snapshot.contains(marker)).toList();
      if (missing.isEmpty()) {
        return;
      }
      Thread.sleep(100);
    } while (System.nanoTime() < deadline);
    assertTrue(missing.isEmpty(), "Collector did not receive " + missing + ":\n" + output);
  }
}
