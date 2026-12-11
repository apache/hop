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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.run.HopRunBase;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

class OtelRuntimeOwnerTest {
  @Test
  void startHooksIgnoreNonLocalEngines() {
    new OtelPipelineStart().callExtensionPoint(null, null, mock(IPipelineEngine.class));
    new OtelWorkflowStart().callExtensionPoint(null, null, mock(IWorkflowEngine.class));

    assertNull(OtelRuntime.getIfPresent());
  }

  @Test
  void oneOwnerClosingKeepsTheSdkForAnotherOwner() {
    try (var first = HopLifecycle.openOwner("host");
        var second = HopLifecycle.openOwner("host")) {
      var runtime = start(first, "first");
      assertSame(runtime, start(second, "second"));
      try (var lease = runtime.registry().acquire(enabledConfig())) {
        assertNotNull(lease);
        first.close();
        assertSame(runtime, OtelRuntime.getIfPresent());
      }
      second.close();
      assertNull(runtime.registry().acquire(enabledConfig()));
      assertNull(OtelRuntime.getIfPresent());
    }
  }

  @Test
  void sequentialHostGenerationsDoNotReuseTheClosedRuntime() {
    final OtelRuntime previous;
    try (var first = HopLifecycle.openOwner(HopLifecycle.OWNER_HOP_RUN)) {
      previous = start(first, "first");
    }
    try (var replacement = HopLifecycle.openOwner(HopLifecycle.OWNER_HOP_RUN)) {
      final var runtime = start(replacement, "second");
      assertNotSame(previous, runtime);
      assertNull(previous.registry().acquire(enabledConfig()));
      try (var lease = runtime.registry().acquire(enabledConfig())) {
        assertNotNull(lease);
      }
    }
  }

  @Test
  void successiveEmbeddedCliInvocationsEachCloseTheirRuntime() {
    final var first = new EmbeddedRun();
    first.run();
    assertTrue(first.owner.isClosed());
    assertNull(first.runtime.registry().acquire(enabledConfig()));
    assertNull(OtelRuntime.getIfPresent());

    final var second = new EmbeddedRun();
    second.run();
    assertNotSame(first.owner, second.owner);
    assertNotSame(first.runtime, second.runtime);
    assertTrue(second.owner.isClosed());
    assertNull(second.runtime.registry().acquire(enabledConfig()));
    assertNull(OtelRuntime.getIfPresent());
  }

  private static final class EmbeddedRun extends HopRunBase {
    private HopLifecycle.Owner owner;
    private OtelRuntime runtime;

    private EmbeddedRun() {
      filename = "probe.hpl";
      cmd = new CommandLine(this);
    }

    @Override
    protected void runPipeline(final CommandLine command, final ILogChannel log) {
      owner = HopLifecycle.executionOwner(log);
      assertNotNull(owner);
      runtime = start(owner, "probe");
      try (var lease = runtime.registry().acquire(enabledConfig())) {
        assertNotNull(lease);
      }
    }
  }

  @Test
  void explicitCloseIsIdempotent() {
    try (var owner = HopLifecycle.openOwner("host")) {
      final var runtime = start(owner, "run");
      try (var lease = runtime.registry().acquire(enabledConfig())) {
        assertNotNull(lease);
        runtime.close();
        runtime.close();
        assertNull(runtime.registry().acquire(enabledConfig()));
      }
    }
  }

  private static OtelRuntime start(final HopLifecycle.Owner owner, final String channel) {
    final var runtime = OtelRuntime.get();
    final var workflow = mock(ILoggingObject.class);
    when(workflow.getLogChannelId()).thenReturn(channel);
    HopLifecycle.bindOwner(workflow, owner);
    runtime.startWorkflow(workflow);
    return runtime;
  }

  private static Map<String, String> enabledConfig() {
    return enabledConfig(null);
  }

  private static Map<String, String> enabledConfig(String serviceName) {
    final var variables = new HashMap<String, String>();
    variables.put("otel.sdk.disabled", "false");
    variables.put("otel.traces.exporter", "none");
    variables.put("otel.metrics.exporter", "none");
    variables.put("otel.logs.exporter", "none");
    if (serviceName != null) {
      variables.put("otel.service.name", serviceName);
    }
    return variables;
  }
}
