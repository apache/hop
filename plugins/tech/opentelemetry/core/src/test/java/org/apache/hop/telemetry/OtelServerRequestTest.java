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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.junit.jupiter.api.Test;

class OtelServerRequestTest {
  @Test
  void enablingExecutionDoesNotEnableHttpAndHttpOverridesDisabledExecution() {
    assertTrue(
        OtelServerRequest.settings(Map.of("otel.sdk.disabled", "false"), Map.of()).isEmpty());
    final var overrides =
        OtelServerRequest.settings(
            Map.of("otel.sdk.disabled", "true", "hop.server.otel.service.name", "server-jvm"),
            Map.of(
                "HOP_SERVER_OTEL_ENABLED", "true", "HOP_SERVER_OTEL_SERVICE_NAME", "server-env"));
    assertEquals("false", overrides.get("otel.sdk.disabled"));
    assertEquals("none", overrides.get("otel.logs.exporter"));
    assertEquals("none", overrides.get("otel.metrics.exporter"));
    assertEquals("server-jvm", overrides.get("otel.service.name"));
  }
}
