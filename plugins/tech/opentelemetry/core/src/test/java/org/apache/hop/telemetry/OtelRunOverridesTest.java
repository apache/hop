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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.junit.jupiter.api.Test;

class OtelRunOverridesTest {

  @Test
  void onlyExplicitOtelDeclarationsUseAlreadyAppliedValues() {
    final var variables = new Variables();
    variables.setVariable("OTEL_SERVICE_NAME", "resolved-run");
    variables.setVariable("otel.exporter.otlp.headers", "authorization=resolved");
    variables.setVariable("OTEL_RESOURCE_ATTRIBUTES", "inherited-process-value");
    variables.setVariable("INPUT_FILE", "private-input");
    final var declarations =
        List.of(
            new DescribedVariable("OTEL_SERVICE_NAME", "${SERVICE}", "keep expression"),
            new DescribedVariable("otel.exporter.otlp.headers", "${HEADER}", ""),
            new DescribedVariable("INPUT_FILE", "private-input", ""),
            new DescribedVariable("OTEL_SDK_DISABLED", "", "inherit"));

    final var overrides = OtelRunOverrides.from(pipeline(variables, declarations));
    assertEquals(
        Map.of(
            "otel.service.name",
            "resolved-run",
            "otel.exporter.otlp.headers",
            "authorization=resolved"),
        overrides);
    assertThrows(UnsupportedOperationException.class, () -> overrides.put("otel.test", "value"));
    assertEquals("${SERVICE}", declarations.getFirst().getValue());
  }

  @Test
  void duplicateAliasesFollowDeclarationOrderAndUnrelatedValuesDoNotChangeIdentity() {
    final var variables = new Variables();
    variables.setVariable("OTEL_SERVICE_NAME", "upper");
    variables.setVariable("otel.service.name", "dotted");
    final var declarations =
        List.of(
            new DescribedVariable("OTEL_SERVICE_NAME", "upper", ""),
            new DescribedVariable("otel.service.name", "dotted", ""));
    final var first = OtelRunOverrides.from(pipeline(variables, declarations));
    variables.setVariable("PASSWORD", "secret");
    assertEquals(Map.of("otel.service.name", "dotted"), first);
    assertEquals(first, OtelRunOverrides.from(pipeline(variables, declarations)));
  }

  @Test
  @SuppressWarnings("unchecked")
  void transformsUseTheirOwningPipelinesRunOverrides() {
    final IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    final var configuration = new PipelineRunConfiguration();
    configuration
        .getConfigurationVariables()
        .add(new DescribedVariable("OTEL_SERVICE_NAME", "run", ""));
    when(pipeline.getPipelineRunConfiguration()).thenReturn(configuration);
    when(pipeline.getVariable("OTEL_SERVICE_NAME")).thenReturn("resolved");
    final var transform = mock(ITransform.class);
    when(transform.getPipeline()).thenReturn(pipeline);
    assertEquals(Map.of("otel.service.name", "resolved"), OtelRunOverrides.from(transform));
  }

  @SuppressWarnings("unchecked")
  private static IPipelineEngine<PipelineMeta> pipeline(
      final Variables variables, final List<DescribedVariable> declarations) {
    final IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    final var configuration = new PipelineRunConfiguration();
    configuration.setConfigurationVariables(declarations);
    when(pipeline.getPipelineRunConfiguration()).thenReturn(configuration);
    when(pipeline.getVariable(anyString()))
        .thenAnswer(invocation -> variables.getVariable(invocation.getArgument(0)));
    return pipeline;
  }
}
