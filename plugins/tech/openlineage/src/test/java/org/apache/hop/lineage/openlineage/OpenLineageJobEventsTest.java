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
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.JobEvent;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.OpenLineageClientUtils;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.LineageDefinitions;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.context.LineageSubjectType;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoLineagePayload;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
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

  /**
   * A pipeline that reads orders.csv twice: once by a transform that knows its columns, once by one
   * that does not. The job event keeps the schema of the first read.
   */
  @Test
  void aLaterDescriptionWithoutSchemaKeepsTheSchemaOfAnEarlierOne() throws Exception {
    wireMock.stubFor(
        post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(201).withBody("{}")));
    LineageContext pipeline =
        LineageContext.builder()
            .subjectType(LineageSubjectType.PIPELINE)
            .pipelineName("orders")
            .logChannelId("33333333-3333-3333-3333-333333333333")
            .putAttribute(LineageDefinitions.ATTR_DEFINITION, "true")
            .build();
    FileIoContentSchema schema =
        FileIoContentSchema.tabularWithMergedTree(
            "csv",
            List.of(
                new FileIoTabularColumn("id", "Integer", 9, 0, null, null, false),
                new FileIoTabularColumn("amount", "Number", 9, 2, null, null, false)));
    long now = System.currentTimeMillis();
    List<LineageEvent> events =
        List.of(
            new LineageEvent(
                "start",
                now,
                LineageEventKind.RUN_LIFECYCLE,
                pipeline,
                new RunLifecycleLineagePayload(RunLifecyclePhase.STARTED, null)),
            new LineageEvent(
                "read-with-schema",
                now,
                LineageEventKind.FILE_IO,
                pipeline,
                new FileIoLineagePayload(
                    FileIoOperation.READ,
                    "file:///data/orders.csv",
                    null,
                    null,
                    true,
                    null,
                    schema)),
            new LineageEvent(
                "read-without-schema",
                now,
                LineageEventKind.FILE_IO,
                pipeline,
                new FileIoLineagePayload(
                    FileIoOperation.READ, "file:///data/orders.csv", null, null, true, null)),
            new LineageEvent(
                "finish",
                now,
                LineageEventKind.RUN_LIFECYCLE,
                pipeline,
                new RunLifecycleLineagePayload(RunLifecyclePhase.FINISHED, null)));
    OpenLineageLineageSink sink = new OpenLineageLineageSink();
    sink.publishDefinitionsOnly();
    sink.init(variables(), new LogChannel("OpenLineagePublishSchema"));

    sink.accept(events);
    sink.shutdown();

    List<LoggedRequest> posts = wireMock.findAll(postRequestedFor(urlEqualTo(ENDPOINT)));
    assertEquals(1, posts.size());
    JsonNode event = MAPPER.readTree(posts.get(0).getBodyAsString());
    assertEquals(List.of("/data/orders.csv"), names(event.path("inputs")));
    assertEquals(
        List.of("id", "amount"),
        names(event.path("inputs").path(0).path("facets").path("schema").path("fields")),
        event.toString());
  }

  /**
   * Two run events of one job: the first reads orders.csv with its schema and a custom facet, the
   * second has it again with empty facets, as a propagated input. The job event keeps both facets
   * and adds what the second one says.
   */
  @Test
  void anInputWithEmptyFacetsInALaterRunEventKeepsTheEarlierFacets() throws Exception {
    OpenLineage ol = new OpenLineage(URI.create("https://hop.apache.org/test"));
    OpenLineage.DatasetFacetsBuilder known =
        ol.newDatasetFacetsBuilder()
            .schema(
                ol.newSchemaDatasetFacet(
                    List.of(
                        ol.newSchemaDatasetFacetFieldsBuilder()
                            .name("id")
                            .type("Integer")
                            .build())));
    known.put("hopCopiedFrom", ol.newDatasetFacet());
    InputDataset withSchema =
        ol.newInputDatasetBuilder()
            .namespace("file")
            .name("/data/orders.csv")
            .facets(known.build())
            .build();
    InputDataset propagated =
        ol.newInputDatasetBuilder()
            .namespace("file")
            .name("/data/orders.csv")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .dataSource(
                        ol.newDatasourceDatasetFacet(
                            "orders.csv", URI.create("file:///data/orders.csv")))
                    .build())
            .build();
    OpenLineage.Job job = ol.newJobBuilder().namespace("hop").name("orders").build();

    List<JobEvent> jobEvents =
        OpenLineageJobEvents.of(
            List.of(runEvent(ol, job, withSchema), runEvent(ol, job, propagated)));

    assertEquals(1, jobEvents.size());
    JsonNode event = MAPPER.readTree(OpenLineageClientUtils.toJson(jobEvents.get(0)));
    JsonNode facets = event.path("inputs").path(0).path("facets");
    assertEquals(1, event.path("inputs").size(), event.toString());
    assertEquals(List.of("id"), names(facets.path("schema").path("fields")), event.toString());
    assertTrue(facets.has("hopCopiedFrom"), event.toString());
    assertEquals("orders.csv", facets.path("dataSource").path("name").asText(), event.toString());
  }

  private static RunEvent runEvent(OpenLineage ol, OpenLineage.Job job, InputDataset input) {
    return ol.newRunEventBuilder()
        .eventType(RunEvent.EventType.COMPLETE)
        .eventTime(ZonedDateTime.now())
        .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
        .job(job)
        .inputs(List.of(input))
        .outputs(List.of())
        .build();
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
