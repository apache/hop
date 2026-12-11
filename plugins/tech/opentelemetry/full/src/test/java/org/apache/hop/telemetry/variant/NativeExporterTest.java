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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.GZIPInputStream;
import org.apache.hop.core.plugins.HopURLClassLoader;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@Tag("junit5")
class NativeExporterTest {
  @TempDir Path incompatibleHost;

  @ParameterizedTest
  @ValueSource(strings = {"none", "gzip"})
  void configuresNativeGrpcForAllSignals(final String compression) throws Exception {
    runInPlugin(
        Map.of(
            "otel.sdk.disabled", "false",
            "otel.traces.exporter", "otlp",
            "otel.metrics.exporter", "otlp",
            "otel.logs.exporter", "otlp",
            "otel.exporter.otlp.protocol", "grpc",
            "otel.exporter.otlp.compression", compression),
        false);
  }

  @ParameterizedTest
  @CsvSource({"none,false", "gzip,false", "none,true", "gzip,true"})
  void exportsAllSignalsFromPrivatePluginUrls(
      final String compression, final boolean signalSpecificLogs) throws Exception {
    final var requests = new ConcurrentHashMap<String, Map<String, String>>();
    final var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            final var headers = exchange.getRequestHeaders();
            final var body = exchange.getRequestBody().readAllBytes();
            final var encoding = headers.getFirst("Content-Encoding");
            final byte[] decoded;
            if ("gzip".equals(encoding)) {
              try (final var gzip = new GZIPInputStream(new ByteArrayInputStream(body))) {
                decoded = gzip.readAllBytes();
              }
            } else {
              decoded = body;
            }
            requests.put(
                exchange.getRequestURI().getPath(),
                Map.of(
                    "authorization", headers.getFirst("Authorization"),
                    "encoding", encoding == null ? "none" : encoding,
                    "content-type", headers.getFirst("Content-Type"),
                    "body-size", Integer.toString(decoded.length)));
            exchange.getResponseHeaders().set("Content-Type", "application/x-protobuf");
            exchange.sendResponseHeaders(200, -1);
          }
        });
    server.start();
    try {
      final var base = "http://127.0.0.1:" + server.getAddress().getPort();
      final var settings = new HashMap<String, String>();
      settings.put("otel.sdk.disabled", "false");
      settings.put("otel.traces.exporter", "otlp");
      settings.put("otel.metrics.exporter", "otlp");
      settings.put("otel.logs.exporter", "otlp");
      settings.put("otel.exporter.otlp.protocol", "http/protobuf");
      settings.put("otel.exporter.otlp.endpoint", base + "/collector/prefix/");
      settings.put("otel.exporter.otlp.headers", "Authorization=Bearer%20general");
      settings.put("otel.exporter.otlp.compression", compression);
      settings.put("otel.metric.export.interval", "3600000");
      settings.put("otel.bsp.schedule.delay", "3600000");
      settings.put("otel.blrp.schedule.delay", "3600000");
      if (signalSpecificLogs) {
        settings.put("otel.exporter.otlp.logs.endpoint", base + "/custom/log-ingest");
        settings.put("otel.exporter.otlp.logs.headers", "Authorization=Bearer%20logs");
      }
      runInPlugin(settings, true);
      for (final var signal : new String[] {"logs", "traces", "metrics"}) {
        final var overridden = signalSpecificLogs && "logs".equals(signal);
        final var path = overridden ? "/custom/log-ingest" : "/collector/prefix/v1/" + signal;
        assertTrue(requests.containsKey(path), () -> "Missing " + path + ": " + requests);
        final var request = requests.get(path);
        assertEquals(overridden ? "Bearer logs" : "Bearer general", request.get("authorization"));
        assertEquals(compression, request.get("encoding"));
        assertEquals("application/x-protobuf", request.get("content-type"));
        assertTrue(Integer.parseInt(request.get("body-size")) > 0);
      }
      assertEquals(3, requests.size());
    } finally {
      server.stop(0);
    }
  }

  private void runInPlugin(final Map<String, String> settings, final boolean emit)
      throws Exception {
    final var urls = new ArrayList<URL>();
    // These are the runtime-scope jars actually staged for the plugin assembly, not surefire's
    // classpath. The host can see its own OTel classes and an incompatible service descriptor.
    try (final var jars = Files.list(Path.of("target", "hop-plugin-lib"))) {
      for (final var jar : jars.filter(path -> path.toString().endsWith(".jar")).toList()) {
        urls.add(jar.toUri().toURL());
      }
    }
    assertFalse(urls.isEmpty(), "Plugin dependencies must be staged before testing");
    // The assembly includes the shared Hop core artifact explicitly, outside hop-plugin-lib.
    urls.add(
        org.apache.hop.telemetry.OtelSdkRegistry.class
            .getProtectionDomain()
            .getCodeSource()
            .getLocation());
    urls.add(NativeExporterTest.class.getProtectionDomain().getCodeSource().getLocation());
    final var thread = Thread.currentThread();
    final var previous = thread.getContextClassLoader();
    final var spi =
        "META-INF/services/io.opentelemetry.sdk.autoconfigure.spi.AutoConfigurationCustomizerProvider";
    final var descriptor = incompatibleHost.resolve(spi);
    Files.createDirectories(descriptor.getParent());
    Files.writeString(descriptor, "java.lang.String\n");
    try (final var host =
            new URLClassLoader(
                new URL[] {incompatibleHost.toUri().toURL()},
                NativeExporterTest.class.getClassLoader());
        final var loader = new HopURLClassLoader(urls.toArray(URL[]::new), host)) {
      assertTrue(Collections.list(loader.getResources(spi)).contains(descriptor.toUri().toURL()));
      assertNotSame(
          host.loadClass("io.opentelemetry.api.OpenTelemetry"),
          loader.loadClass("io.opentelemetry.api.OpenTelemetry"));
      thread.setContextClassLoader(host);
      loader
          .loadClass("org.apache.hop.telemetry.variant.NativeExporterProbe")
          .getMethod("export", Map.class, boolean.class)
          .invoke(null, settings, emit);
      assertSame(host, thread.getContextClassLoader());
    } finally {
      thread.setContextClassLoader(previous);
    }
  }
}
