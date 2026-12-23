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
package org.apache.hop.pipeline.transforms.kafka.shared;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageHubBootstrap;
import org.apache.hop.lineage.model.DatasetIoLineagePayload;
import org.apache.hop.lineage.model.DatasetIoOperation;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transforms.kafka.consumer.KafkaConsumerInputMeta;
import org.apache.hop.pipeline.transforms.kafka.producer.KafkaProducerOutputMeta;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** The topics a Kafka transform reports, named as DataHub's Kafka source and OpenLineage do. */
class KafkaLineageTest {

  @Test
  void theNamespaceIsTheFirstBootstrapServer() {
    assertEquals("kafka://kafka:9092", KafkaLineage.namespace("kafka:9092"));
    assertEquals("kafka://a:9093", KafkaLineage.namespace(" a:9093 , b:9093"));
    assertEquals("kafka://broker:9093", KafkaLineage.namespace("SASL_SSL://broker:9093"));
    assertEquals("kafka://broker:9092", KafkaLineage.namespace("broker"), "Kafka's default port");
    assertNull(KafkaLineage.namespace(""));
    assertNull(KafkaLineage.namespace(null));
  }

  private static ITransform transform() {
    ITransform transform = mock(ITransform.class);
    ILogChannel log = mock(ILogChannel.class);
    when(log.getLogChannelId()).thenReturn("kafka-run");
    when(transform.getLogChannel()).thenReturn(log);
    when(transform.getTransformName()).thenReturn("Kafka producer");
    when(transform.resolve(anyString())).thenAnswer(inv -> inv.getArgument(0));
    PipelineMeta meta = new PipelineMeta();
    meta.setName("orders");
    @SuppressWarnings("unchecked")
    IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    when(pipeline.getPipelineMeta()).thenReturn(meta);
    when(pipeline.getLogChannelId()).thenReturn("pipeline-run");
    when(transform.getPipeline()).thenReturn(pipeline);
    return transform;
  }

  private static LineageHub hub(boolean enabled) {
    LineageHub hub = mock(LineageHub.class);
    when(hub.isEnabled()).thenReturn(enabled);
    return hub;
  }

  @Test
  void eachTopicIsReportedTheFirstTime() {
    LineageHub hub = hub(true);
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      KafkaLineage lineage =
          new KafkaLineage(transform(), DatasetIoOperation.WRITE, "kafka:9092,other:9092");
      lineage.topic("orders");
      lineage.topic("orders");
      lineage.topic("payments");
      lineage.topic("");
    }

    ArgumentCaptor<LineageEvent> events = ArgumentCaptor.forClass(LineageEvent.class);
    verify(hub, times(2)).emit(events.capture());
    List<LineageEvent> emitted = events.getAllValues();
    assertEquals(LineageEventKind.DATASET_IO, emitted.get(0).getKind());
    DatasetIoLineagePayload orders = (DatasetIoLineagePayload) emitted.get(0).getPayload();
    assertEquals(DatasetIoOperation.WRITE, orders.getOperation());
    assertEquals("kafka://kafka:9092", orders.getNamespace());
    assertEquals("orders", orders.getName());
    assertEquals("payments", ((DatasetIoLineagePayload) emitted.get(1).getPayload()).getName());
  }

  /** A topic taken from a field can have any number of values: the set stops growing. */
  @Test
  void theTopicsReportedStopAtTheCap() {
    LineageHub hub = hub(true);
    KafkaLineage lineage;
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      lineage = new KafkaLineage(transform(), DatasetIoOperation.WRITE, "kafka:9092");
      for (int i = 0; i < KafkaLineage.MAX_TOPICS + 50; i++) {
        lineage.topic("topic-" + i);
      }
    }

    assertEquals(KafkaLineage.MAX_TOPICS, lineage.reported().size());
  }

  @Test
  void theServersAreTheOnesTheProducerConnectsTo() {
    UnaryOperator<String> resolve = v -> v == null ? null : v.replace("${BROKER}", "broker:9093");
    assertEquals(
        "kafka:9092", KafkaLineage.bootstrapServers("kafka:9092", List.of(), resolve), "no option");
    assertEquals(
        "broker:9093",
        KafkaLineage.bootstrapServers(
            "kafka:9092",
            List.of(
                new KafkaOption("acks", "all"), new KafkaOption("bootstrap.servers", "${BROKER}")),
            resolve),
        "the option replaces the transform's own value");
    assertEquals(
        "broker:9093",
        KafkaLineage.bootstrapServers(
            null, List.of(new KafkaOption("bootstrap.servers", "${BROKER}")), resolve),
        "only the option");
    assertEquals(
        "kafka://broker:9093",
        KafkaLineage.namespace(
            KafkaLineage.bootstrapServers(
                "", List.of(new KafkaOption("bootstrap.servers", "broker:9093")), resolve)));
  }

  /** With lineage off, the default, a row costs a field check: the run is asked once. */
  @Test
  void whetherLineageIsOnIsAskedOnce() {
    LineageHub hub = hub(false);
    KafkaLineage lineage;
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      lineage =
          new KafkaLineage(
              transform(),
              DatasetIoOperation.WRITE,
              () -> {
                throw new AssertionError("Disabled lineage must not resolve bootstrap servers");
              });
      for (int i = 0; i < 100; i++) {
        assertFalse(lineage.wants("orders"));
        lineage.topic("orders");
      }
    }

    verify(hub, times(1)).isEnabled();
    verify(hub, never()).emit(Mockito.any());
  }

  @Test
  void aTopicIsWantedUntilItIsReported() {
    LineageHub hub = hub(true);
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      KafkaLineage lineage = new KafkaLineage(transform(), DatasetIoOperation.WRITE, "kafka:9092");
      assertTrue(lineage.wants("orders"));
      assertFalse(lineage.wants(""));
      lineage.topic("orders");
      assertFalse(lineage.wants("orders"));
      assertTrue(lineage.wants("payments"));
    }
  }

  /** Only a refusal is reported as failed, once per run: it marks the row counters uncounted. */
  @Test
  void aRefusedWriteIsReportedOnce() {
    LineageHub hub = hub(true);
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      KafkaLineage lineage = new KafkaLineage(transform(), DatasetIoOperation.WRITE, "kafka:9092");
      lineage.failed("ordrs", new IllegalStateException("UNKNOWN_TOPIC_OR_PARTITION"));
      lineage.failed("ordrs", new IllegalStateException("UNKNOWN_TOPIC_OR_PARTITION"));
      lineage.failed("other", null);
      assertTrue(lineage.wants("ordrs"), "a refused topic is not reported as written");
    }

    ArgumentCaptor<LineageEvent> events = ArgumentCaptor.forClass(LineageEvent.class);
    verify(hub, times(1)).emit(events.capture());
    DatasetIoLineagePayload failed = (DatasetIoLineagePayload) events.getValue().getPayload();
    assertFalse(failed.isSuccess());
    assertEquals("ordrs", failed.getName());
    assertEquals("UNKNOWN_TOPIC_OR_PARTITION", failed.getMessage());
  }

  /** A consumer reports a topic once partitions of it are assigned, not on subscribing. */
  @Test
  void aConsumerReportsTheTopicsItWasAssigned() {
    LineageHub hub = hub(true);
    KafkaLineage lineage;
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      lineage = new KafkaLineage(transform(), DatasetIoOperation.READ, "kafka:9092");
      List<String> subscribed = List.of("orders", "ordres");
      assertTrue(lineage.wantsAny(subscribed));

      lineage.assigned(Set.of());
      lineage.assigned(Set.of(new TopicPartition("orders", 0), new TopicPartition("orders", 1)));
      lineage.assigned(Set.of(new TopicPartition("orders", 0)));

      assertTrue(lineage.wantsAny(subscribed), "ordres has no partitions: not read");
      assertFalse(lineage.wantsAny(List.of("orders")));
    }

    verify(hub, times(1)).emit(Mockito.any());
    assertEquals(Set.of("orders"), lineage.reported());
  }

  @Test
  void withLineageOffNothingIsReportedOrKept() {
    LineageHub hub = hub(false);
    KafkaLineage lineage;
    try (MockedStatic<LineageHubBootstrap> bootstrap =
            Mockito.mockStatic(LineageHubBootstrap.class);
        MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      final var enabled = hub.isEnabled();
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(enabled);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      lineage = new KafkaLineage(transform(), DatasetIoOperation.READ, "kafka:9092");
      lineage.topic("orders");
      lineage.assigned(Set.of(new TopicPartition("orders", 0)));
      lineage.failed("orders", null);
      assertFalse(lineage.wantsAny(List.of("orders")));
    }

    verify(hub, never()).emit(Mockito.any());
    assertTrue(lineage.reported().isEmpty());
  }

  @Test
  void theMetasDeclareTheTopicsARunReports() {
    Variables variables = new Variables();
    variables.setVariable("BROKER", "broker:9093");
    variables.setVariable("TOPIC", "orders");

    KafkaConsumerInputMeta consumer = new KafkaConsumerInputMeta();
    consumer.setDirectBootstrapServers("${BROKER}");
    consumer.setTopics(List.of("${TOPIC}", "payments", "orders", ""));
    assertEquals(
        List.of(
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.READ, "kafka://broker:9093", "orders"),
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.READ, "kafka://broker:9093", "payments")),
        consumer.declaredLineage(variables, null));

    KafkaProducerOutputMeta producer = new KafkaProducerOutputMeta();
    producer.setDirectBootstrapServers("ignored:9092");
    producer.setOptions(
        new ArrayList<>(List.of(new KafkaOption("bootstrap.servers", "${BROKER}"))));
    producer.setTopic("${TOPIC}");
    assertEquals(
        List.of(
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.WRITE, "kafka://broker:9093", "orders")),
        producer.declaredLineage(variables, null),
        "the bootstrap.servers option wins, as in the producer's configuration");

    producer.setTopicInField(true);
    producer.setTopicField("topic");
    assertTrue(producer.declaredLineage(variables, null).isEmpty(), "only known at runtime");

    consumer.setDirectBootstrapServers("");
    assertTrue(consumer.declaredLineage(variables, null).isEmpty(), "no cluster, no topic");
  }
}
