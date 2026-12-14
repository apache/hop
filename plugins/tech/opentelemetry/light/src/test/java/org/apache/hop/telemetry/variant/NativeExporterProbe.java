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

import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.GrpcSenderProvider;
import io.opentelemetry.sdk.common.export.HttpSenderProvider;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.TimeUnit;
import org.apache.hop.telemetry.OtelSdkRegistry;

/** Runs inside the isolated plugin loader, without depending on the test runner's SDK. */
public final class NativeExporterProbe {
  private NativeExporterProbe() {}

  public static void export(final Map<String, String> settings, final boolean emit) {
    final var loader = NativeExporterProbe.class.getClassLoader();
    final var grpc = "grpc".equals(settings.get("otel.exporter.otlp.protocol"));
    final var providers =
        grpc
            ? ServiceLoader.load(GrpcSenderProvider.class, loader).stream().count()
            : ServiceLoader.load(HttpSenderProvider.class, loader).stream().count();
    if (providers != 1) {
      throw new AssertionError("Expected exactly one native sender provider, found " + providers);
    }
    try (final var registry = new OtelSdkRegistry(loader);
        final var lease = registry.acquire(settings)) {
      final var sdk = (OpenTelemetrySdk) lease.getOpenTelemetry();
      if (!lease.isTracesEnabled() || !lease.isMetricsEnabled() || !lease.isLogsEnabled()) {
        throw new AssertionError("Expected all three native pipelines");
      }
      if (emit) {
        sdk.getLogsBridge()
            .get("native-exporter-test")
            .logRecordBuilder()
            .setBody("native log")
            .emit();
        sdk.getTracer("native-exporter-test").spanBuilder("native span").startSpan().end();
        sdk.getMeter("native-exporter-test").counterBuilder("native.counter").build().add(1);
        flush(sdk.getSdkLoggerProvider().forceFlush());
        flush(sdk.getSdkTracerProvider().forceFlush());
        flush(sdk.getSdkMeterProvider().forceFlush());
      }
    }
  }

  private static void flush(final CompletableResultCode result) {
    result.join(10, TimeUnit.SECONDS);
    if (!result.isSuccess()) {
      throw new AssertionError("Native exporter did not flush successfully");
    }
  }
}
