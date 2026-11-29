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

package org.apache.hop.lineage.openlineage;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.LineageDefinitions;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.context.LineageSubjectType;
import org.apache.hop.lineage.model.FileIoLineagePayload;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.RunLifecycleLineagePayload;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.lineage.spi.LineageSinkHealth;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** A sink that takes definitions only sends job events, without the made-up runs. */
class OpenLineageJobEventsTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String ENDPOINT = "/api/v1/lineage";

  @RegisterExtension
  static WireMockExtension wireMock =
      WireMockExtension.newInstance().options(wireMockConfig().dynamicPort()).build();

  @TempDir Path spoolFolder;

  @BeforeAll
  static void initLogStore() {
    HopLogStore.init();
  }

  @BeforeEach
  void reset() {
    wireMock.resetAll();
  }

  private Variables variables() {
    Variables variables = new Variables();
    variables.setVariable(
        OpenLineageSinkConfig.VAR_URL, "http://localhost:" + wireMock.getPort() + ENDPOINT);
    variables.setVariable(OpenLineageSinkConfig.VAR_NAMESPACE, "hop-publish");
    variables.setVariable(OpenLineageSinkConfig.VAR_FILE_SPEC_NAMING, "Y");
    variables.setVariable(OpenLineageSinkConfig.VAR_SPOOL_DIR, spoolFolder.toString());
    variables.setVariable(OpenLineageSinkConfig.VAR_MAX_RETRIES, "0");
    variables.setVariable(OpenLineageSinkConfig.VAR_RETRY_BACKOFF_MS, "1");
    return variables;
  }

  /** The events of a pipeline published without running it: it reads one file and writes one. */
  private static List<LineageEvent> definitionOfOrders() {
    LineageContext pipeline =
        LineageContext.builder()
            .subjectType(LineageSubjectType.PIPELINE)
            .pipelineName("orders")
            .logChannelId("22222222-2222-2222-2222-222222222222")
            .putAttribute(LineageDefinitions.ATTR_DEFINITION, "true")
            .build();
    long now = System.currentTimeMillis();
    return List.of(
        new LineageEvent(
            "start",
            now,
            LineageEventKind.RUN_LIFECYCLE,
            pipeline,
            new RunLifecycleLineagePayload(RunLifecyclePhase.STARTED, null)),
        new LineageEvent(
            "read",
            now,
            LineageEventKind.FILE_IO,
            pipeline,
            new FileIoLineagePayload(
                FileIoOperation.READ, "file:///data/orders.csv", null, null, true, null)),
        new LineageEvent(
            "write",
            now,
            LineageEventKind.FILE_IO,
            pipeline,
            new FileIoLineagePayload(
                FileIoOperation.WRITE, null, "file:///data/totals.csv", null, true, null)),
        new LineageEvent(
            "finish",
            now,
            LineageEventKind.RUN_LIFECYCLE,
            pipeline,
            new RunLifecycleLineagePayload(RunLifecyclePhase.FINISHED, null)));
  }

  private static List<String> names(JsonNode datasets) {
    List<String> names = new ArrayList<>();
    datasets.forEach(dataset -> names.add(dataset.path("name").asText()));
    return names;
  }

  @Test
  void aDefinitionIsOneJobEventWithWhatTheJobReadsAndWrites() throws Exception {
    wireMock.stubFor(
        post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(201).withBody("{}")));
    OpenLineageLineageSink sink = new OpenLineageLineageSink();
    assertTrue(sink.publishDefinitionsOnly());
    sink.init(variables(), new LogChannel("OpenLineagePublish"));

    sink.accept(definitionOfOrders());
    LineageSinkHealth health = sink.health();
    sink.shutdown();

    List<LoggedRequest> posts = wireMock.findAll(postRequestedFor(urlEqualTo(ENDPOINT)));
    assertEquals(1, posts.size());
    JsonNode event = MAPPER.readTree(posts.get(0).getBodyAsString());
    assertFalse(event.has("run"), event.toString());
    assertFalse(event.has("eventType"), event.toString());
    assertEquals("hop-publish", event.path("job").path("namespace").asText());
    assertEquals("orders", event.path("job").path("name").asText());
    assertEquals(List.of("/data/orders.csv"), names(event.path("inputs")));
    assertEquals(List.of("/data/totals.csv"), names(event.path("outputs")));
    assertEquals(1, health.sent());
    assertEquals(0, health.failed());
    // Delivered before the publication ends: nothing in a spool
    try (var files = Files.list(spoolFolder)) {
      assertEquals(0, files.count());
    }
  }

  @Test
  void aJobEventTheCollectorRefusesIsCountedAsRefused() throws Exception {
    wireMock.stubFor(
        post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(400).withBody("bad")));
    OpenLineageLineageSink sink = new OpenLineageLineageSink();
    sink.publishDefinitionsOnly();
    sink.init(variables(), new LogChannel("OpenLineagePublishRefused"));

    sink.accept(definitionOfOrders());
    LineageSinkHealth health = sink.health();
    sink.shutdown();

    assertEquals(0, health.sent());
    assertEquals(1, health.rejected());
    assertTrue(health.lastError().contains("400"), health.lastError());
  }

  @Test
  void aJobEventTheCollectorDoesNotAnswerIsNotDelivered() throws Exception {
    wireMock.stubFor(post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(503)));
    OpenLineageLineageSink sink = new OpenLineageLineageSink();
    sink.publishDefinitionsOnly();
    sink.init(variables(), new LogChannel("OpenLineagePublishDown"));

    sink.accept(definitionOfOrders());
    LineageSinkHealth health = sink.health();
    sink.shutdown();

    assertEquals(0, health.sent());
    assertEquals(1, health.dropped());
  }
}
