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

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.failure.FailureClassifier;
import org.apache.hop.core.failure.FailureComponent;
import org.apache.hop.execution.context.ExecutionAttributes;

/**
 * Shared span-building helpers for the Hop → OTel bridge. All attribute publishing is bounded and
 * backend neutral: no resources, metric dimensions, baggage or row values are ever derived from
 * custom attributes here.
 */
final class TelemetrySpans {

  private TelemetrySpans() {}

  static void publishComponentAttributes(
      final OtelConsumerSupport.ActiveSpan record,
      final String kind,
      final ExecutionAttributes.ExportSnapshot snapshot) {
    final var attributes = Attributes.builder();
    final var prefix = "hop." + kind + ".";
    boolean dropped = false;
    for (final var entry : snapshot.values().entrySet()) {
      final var key = entry.getKey();
      final var value = entry.getValue();
      if (!key.startsWith(prefix)) {
        dropped = true;
      } else if (value instanceof Boolean flag) {
        attributes.put(key, flag);
      } else if (value instanceof Long count) {
        attributes.put(key, count);
      } else if (value instanceof Double number) {
        attributes.put(key, number);
      } else if (value instanceof String choice) {
        attributes.put(key, choice);
      } else {
        dropped = true;
      }
    }
    record.span.setAllAttributes(attributes.build());
    if (dropped && record.metricsOn) {
      record.metrics.recordDropped("traces", "invalid-attribute");
    }
  }

  /** Export only structured failure metadata, never exception or log text. */
  static void recordFailure(Span span, ExecutionFailure failure) {
    if (failure == null) {
      return;
    }
    final var attributes = Attributes.builder();
    if (failure.getFailureId() != null) {
      attributes.put("hop.failure.id", failure.getFailureId());
    }
    if (failure.getPhase() != null) {
      attributes.put("hop.failure.phase", failure.getPhase().name());
    }
    if (failure.getCategory() != null) {
      attributes.put("hop.failure.category", failure.getCategory().name());
    }
    final var cause = failure.getCause();
    if (cause != null && !cause.isFromLog()) {
      final var exceptionClass = cause.getExceptionClass();
      if (FailureClassifier.isKnownExceptionClass(exceptionClass)) {
        attributes.put("hop.failure.exception.class", exceptionClass);
      }
    }
    final var component = failure.getComponent();
    if (component != null) {
      final var transform = FailureComponent.KIND_TRANSFORM.equals(component.getKind());
      final var action = FailureComponent.KIND_ACTION.equals(component.getKind());
      if (transform || action) {
        attributes.put("hop.failure.component.kind", transform ? "transform" : "action");
        if (component.getExecutionId() != null) {
          attributes.put("hop.failure.component.execution.id", component.getExecutionId());
        }
        if (transform && component.getCopyNr() >= 0) {
          attributes.put("hop.failure.component.copy", (long) component.getCopyNr());
        }
      }
    }
    if (failure.getCausedBy() != null && failure.getCausedBy().getFailureId() != null) {
      attributes.put("hop.failure.cause.id", failure.getCausedBy().getFailureId());
    }
    final var root = failure.getRootCause();
    if (root != failure && root.getFailureId() != null) {
      attributes.put("hop.failure.root.id", root.getFailureId());
    }
    span.addEvent("hop.failure", attributes.build());
  }
}
