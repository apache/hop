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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.workflow.engine.IWorkflowEngine;

/**
 * Adapts explicit Hop run-configuration declarations to native OTel property overrides.
 *
 * <p>Values have already been applied and resolved by Hop's engine factory. This adapter does not
 * read process settings, resolve expressions again or interpret OTel properties. Inherited Hop
 * variables have no origin information: enumerating them would incorrectly promote imported
 * environment values above JVM properties. Only declared run overrides cross this boundary.
 */
public final class OtelRunOverrides {

  private OtelRunOverrides() {}

  public static Map<String, String> from(final IVariables execution) {
    if (execution instanceof ITransform transform) {
      return from(transform.getPipeline());
    }
    if (execution instanceof IPipelineEngine<?> pipeline) {
      final var configuration = pipeline.getPipelineRunConfiguration();
      return configuration == null
          ? Map.of()
          : from(pipeline, configuration.getConfigurationVariables());
    }
    if (execution instanceof IWorkflowEngine<?> workflow) {
      final var configuration = workflow.getWorkflowRunConfiguration();
      return configuration == null
          ? Map.of()
          : from(workflow, configuration.getConfigurationVariables());
    }
    return Map.of();
  }

  private static Map<String, String> from(
      final IVariables variables, final List<DescribedVariable> declarations) {
    final var overrides = new LinkedHashMap<String, String>();
    for (final var declaration : declarations) {
      final var name = declaration.getName();
      // Mirror which declarations the factory applies, not its resolution logic.
      if (name == null
          || name.isEmpty()
          || declaration.getValue() == null
          || declaration.getValue().isEmpty()) {
        continue;
      }
      final var normalized = name.toLowerCase(Locale.ROOT).replace('_', '.');
      if (normalized.startsWith("otel.")) {
        final var value = variables.getVariable(name);
        if (value != null) {
          overrides.put(normalized, value);
        }
      }
    }
    return Map.copyOf(overrides);
  }
}
