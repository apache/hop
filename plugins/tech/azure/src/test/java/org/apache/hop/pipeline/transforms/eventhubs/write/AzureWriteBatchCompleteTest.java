/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hop.pipeline.transforms.eventhubs.write;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.microsoft.azure.eventhubs.EventData;
import com.microsoft.azure.eventhubs.EventHubClient;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

/**
 * The Event Hubs writer sends the messages that wait in its buffer when a batch of rows is
 * complete, such as at the end of a Beam bundle, and sends nothing when no message waits.
 */
class AzureWriteBatchCompleteTest {

  private AzureWriterData data;
  private EventHubClient client;
  private AzureWrite transform;
  private final List<Integer> sentSizes = new ArrayList<>();

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    AzureWriterMeta meta = new AzureWriterMeta();
    TransformMeta transformMeta = new TransformMeta("Event Hubs writer", meta);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(transformMeta);
    Pipeline pipeline = new LocalPipelineEngine(pipelineMeta);
    data = new AzureWriterData();
    transform = new AzureWrite(transformMeta, meta, data, 0, pipelineMeta, pipeline);

    client = mock(EventHubClient.class);
    doAnswer(
            invocation -> {
              Iterable<EventData> events = invocation.getArgument(0);
              int size = 0;
              for (EventData ignored : events) {
                size++;
              }
              sentSizes.add(size);
              return null;
            })
        .when(client)
        .sendSync(ArgumentMatchers.<Iterable<EventData>>any());
    data.eventHubClient = client;
    data.batchSize = 10;
    data.list = new LinkedList<>();
  }

  private static EventData message(String text) {
    return EventData.create(text.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  void aCompletedBatchSendsTheWaitingMessages() throws Exception {
    data.list.add(message("a"));
    data.list.add(message("b"));

    transform.batchComplete();

    assertEquals(List.of(2), sentSizes);
    assertTrue(data.list.isEmpty(), "the buffer is empty for the next batch");
  }

  @Test
  void aCompletedBatchWithoutMessagesSendsNothing() throws Exception {
    transform.batchComplete();

    verify(client, never()).sendSync(ArgumentMatchers.<Iterable<EventData>>any());
  }

  @Test
  void messagesSentOneByOneLeaveNothingToSend() throws Exception {
    data.batchSize = 1;
    data.list = null;

    transform.batchComplete();

    verify(client, never()).sendSync(ArgumentMatchers.<Iterable<EventData>>any());
  }
}
