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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/** Verifies that a real Collector decodes signals from the staged Light plugin. */
@Tag("junit5")
@Testcontainers(disabledWithoutDocker = true)
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class LightOtelCollectorTest {
  private static final int OTLP_HTTP_PORT = 4318;

  @Container
  @SuppressWarnings("resource")
  final GenericContainer<?> collector =
      new GenericContainer<>(
              DockerImageName.parse(
                  "otel/opentelemetry-collector:0.166.0@sha256:5dfb40297a8da893e4e9b6b98d3ddbdd9082f73611170d6381e355e08b235334"))
          .withCopyFileToContainer(
              MountableFile.forClasspathResource("collector.yaml"), "/etc/otelcol/config.yaml")
          .withExposedPorts(OTLP_HTTP_PORT)
          .waitingFor(Wait.forLogMessage(".*Everything is ready\\. Begin running.*\\n", 1));

  @TempDir Path incompatibleHost;

  @ParameterizedTest
  @ValueSource(strings = {"none", "gzip"})
  @Timeout(60)
  void exportsAllSignalsOverLightDefaultTransport(final String compression) throws Exception {
    final var endpoint =
        new URI(
            "http",
            null,
            collector.getHost(),
            collector.getMappedPort(OTLP_HTTP_PORT),
            null,
            null,
            null);
    // Leave the transport unset so the plugin must supply its HTTP default.
    NativeExporterTest.runInPlugin(
        Map.of(
            "otel.sdk.disabled", "false",
            "otel.traces.exporter", "otlp",
            "otel.metrics.exporter", "otlp",
            "otel.logs.exporter", "otlp",
            "otel.exporter.otlp.endpoint", endpoint.toString(),
            "otel.exporter.otlp.compression", compression),
        incompatibleHost);

    final var expected =
        List.of("Name           : native span", "Name: native.counter", "native log");
    final var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    while (true) {
      final var output = collector.getLogs();
      final var missing = expected.stream().filter(marker -> !output.contains(marker)).toList();
      if (missing.isEmpty()) {
        return;
      }
      assertTrue(
          System.nanoTime() < deadline,
          () -> "Collector did not receive " + missing + ":\n" + output);
      Thread.sleep(100);
    }
  }
}
