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

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.www.ServerRequestObservation;

/** Incoming HTTP tracing is configured separately from execution telemetry. */
@ExtensionPoint(
    id = "OtelServerRequest",
    extensionPointId = "HopServerRequest",
    description = "Traces incoming Hop Server HTTP requests")
public class OtelServerRequest implements IExtensionPoint<ServerRequestObservation> {
  @Override
  public void callExtensionPoint(
      final ILogChannel log, final IVariables variables, final ServerRequestObservation request) {
    final var overrides = settings(System.getProperties(), System.getenv());
    if (!overrides.isEmpty()) {
      OtelRuntime.get().startServerRequest(request, overrides);
    }
  }

  static Map<String, String> settings(final Map<?, ?> properties, final Map<String, String> env) {
    if (!"true".equalsIgnoreCase(setting("enabled", "ENABLED", properties, env))) {
      return Map.of();
    }
    final var overrides = new LinkedHashMap<String, String>();
    overrides.put("otel.sdk.disabled", "false");
    overrides.put("otel.metrics.exporter", "none");
    overrides.put("otel.logs.exporter", "none");
    // Explicit server settings beat the corresponding process settings. Use a signal-specific
    // override for endpoint/protocol settings if the normal process config supplies one.
    for (final var pair :
        Map.of(
                "service.name", "SERVICE_NAME",
                "exporter.otlp.endpoint", "EXPORTER_OTLP_ENDPOINT",
                "exporter.otlp.protocol", "EXPORTER_OTLP_PROTOCOL",
                "exporter.otlp.compression", "EXPORTER_OTLP_COMPRESSION",
                "exporter.otlp.traces.endpoint", "EXPORTER_OTLP_TRACES_ENDPOINT",
                "exporter.otlp.traces.protocol", "EXPORTER_OTLP_TRACES_PROTOCOL",
                "exporter.otlp.traces.compression", "EXPORTER_OTLP_TRACES_COMPRESSION",
                "traces.exporter", "TRACES_EXPORTER")
            .entrySet()) {
      final var value = setting(pair.getKey(), pair.getValue(), properties, env);
      if (value != null && !value.isBlank()) {
        overrides.put("otel." + pair.getKey(), value);
      }
    }
    return Map.copyOf(overrides);
  }

  private static String setting(
      final String key,
      final String envKey,
      final Map<?, ?> properties,
      final Map<String, String> env) {
    if (properties.get("hop.server.otel." + key) instanceof String value) {
      return value;
    }
    return env.get("HOP_SERVER_OTEL_" + envKey);
  }
}
