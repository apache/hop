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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.DoubleHistogramBuilder;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongCounterBuilder;
import io.opentelemetry.api.metrics.Meter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Bounded-dimension behavior of the Hop execution metrics facade. */
class OtelMetricsTest {

  private Meter meter;
  private LongCounter started;
  private LongCounter completed;
  private LongCounter rows;
  private LongCounter dropped;
  private DoubleHistogram duration;
  private LongCounterBuilder startBuilder;
  private LongCounterBuilder completeBuilder;
  private LongCounterBuilder rowsBuilder;
  private LongCounterBuilder droppedBuilder;
  private DoubleHistogramBuilder durationBuilder;
  private OtelMetrics metrics;

  @BeforeEach
  void setUp() {
    meter = mock(Meter.class);
    started = mock(LongCounter.class);
    completed = mock(LongCounter.class);
    rows = mock(LongCounter.class);
    dropped = mock(LongCounter.class);
    duration = mock(DoubleHistogram.class);
    startBuilder = mock(LongCounterBuilder.class);
    completeBuilder = mock(LongCounterBuilder.class);
    rowsBuilder = mock(LongCounterBuilder.class);
    droppedBuilder = mock(LongCounterBuilder.class);
    durationBuilder = mock(DoubleHistogramBuilder.class);

    when(meter.counterBuilder(OtelMetrics.EXECUTION_STARTED)).thenReturn(startBuilder);
    when(startBuilder.setUnit("{execution}")).thenReturn(startBuilder);
    when(startBuilder.build()).thenReturn(started);

    when(meter.counterBuilder(OtelMetrics.EXECUTION_COMPLETED)).thenReturn(completeBuilder);
    when(completeBuilder.setUnit("{execution}")).thenReturn(completeBuilder);
    when(completeBuilder.build()).thenReturn(completed);

    when(meter.counterBuilder(OtelMetrics.EXECUTION_ROWS)).thenReturn(rowsBuilder);
    when(rowsBuilder.setUnit("{row}")).thenReturn(rowsBuilder);
    when(rowsBuilder.build()).thenReturn(rows);

    when(meter.counterBuilder(OtelMetrics.TELEMETRY_DROPPED)).thenReturn(droppedBuilder);
    when(droppedBuilder.setUnit("{item}")).thenReturn(droppedBuilder);
    when(droppedBuilder.build()).thenReturn(dropped);

    when(meter.histogramBuilder(OtelMetrics.EXECUTION_DURATION)).thenReturn(durationBuilder);
    when(durationBuilder.setUnit("s")).thenReturn(durationBuilder);
    when(durationBuilder.build()).thenReturn(duration);

    metrics = new OtelMetrics(meter);
  }

  @Test
  void recordsStartedWithKindDimension() {
    metrics.recordStarted("transform");
    verify(started)
        .add(eq(1L), eq(Attributes.of(AttributeKey.stringKey(OtelMetrics.DIM_KIND), "transform")));
  }

  @Test
  void recordsCompletedWithKindAndOutcome() {
    metrics.recordCompleted("transform", "success");
    verify(completed)
        .add(
            eq(1L),
            eq(
                Attributes.of(
                    AttributeKey.stringKey(OtelMetrics.DIM_KIND), "transform",
                    AttributeKey.stringKey(OtelMetrics.DIM_OUTCOME), "success")));
  }

  @Test
  void recordsDurationOnlyWhenFiniteAndNonNegative() {
    metrics.recordDurationSeconds("action", "failure", 1.5);
    verify(duration)
        .record(
            eq(1.5d),
            eq(
                Attributes.of(
                    AttributeKey.stringKey(OtelMetrics.DIM_KIND), "action",
                    AttributeKey.stringKey(OtelMetrics.DIM_OUTCOME), "failure")));

    metrics.recordDurationSeconds("action", "failure", Double.NaN);
    metrics.recordDurationSeconds("action", "failure", -1.0);
    // Exactly one recorded measurement; NaN and negative never reached the histogram.
    assertEquals(1, org.mockito.Mockito.mockingDetails(duration).getInvocations().size());
  }

  @Test
  void recordsRowsOnlyForPositiveCounts() {
    metrics.recordRows("transform", "read", 42);
    verify(rows)
        .add(
            eq(42L),
            eq(
                Attributes.of(
                    AttributeKey.stringKey(OtelMetrics.DIM_KIND),
                    "transform",
                    AttributeKey.stringKey(OtelMetrics.DIM_ROW_KIND),
                    "read")));

    // Zero is a valid measurement (no rows); negative is rejected entirely.
    metrics.recordRows("transform", "read", 0);
    metrics.recordRows("transform", "read", -1);
    assertEquals(2, org.mockito.Mockito.mockingDetails(rows).getInvocations().size());
  }

  @Test
  void dropsUseBoundedSignalAndReason() {
    metrics.recordDropped("metrics", "exporter-outage");
    verify(dropped)
        .add(
            eq(1L),
            eq(
                Attributes.of(
                    AttributeKey.stringKey(OtelMetrics.DIM_SIGNAL), "metrics",
                    AttributeKey.stringKey(OtelMetrics.DIM_REASON), "exporter-outage")));
  }

  @Test
  void unrecognizedDimensionsCollapseToUnknown() {
    // Arbitrary values must not create new series.
    String nasty = "multi\nline" + "x".repeat(200);
    metrics.recordStarted(nasty);
    verify(started)
        .add(eq(1L), eq(Attributes.of(AttributeKey.stringKey(OtelMetrics.DIM_KIND), "unknown")));
  }

  @Test
  void instrumentsAreBuiltLazilyOnce() {
    metrics.recordStarted("transform");
    metrics.recordStarted("workflow");
    // Builder invoked once per instrument (double-checked lazy init).
    verify(startBuilder).build();
    verify(started, org.mockito.Mockito.times(2)).add(anyLong(), any(Attributes.class));
  }
}
