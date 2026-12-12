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
package org.apache.hop.lineage.datahub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.spi.ILineageSink;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.Test;

class DataHubPublisherDocumentsTest {

  /**
   * A sink that doesn't keep count has no health (null, the ILineageSink default). The documents
   * then can't be checked one by one and are all sent, instead of failing with an NPE.
   */
  @Test
  void sinkWithoutHealthGetsAllDocuments() throws Exception {
    List<LineageEvent> accepted = new ArrayList<>();
    ILineageSink sink = accepted::addAll;
    HopEvents events = new HopEvents("orders");
    List<LineageEvent> documents = List.of(events.graph("a>b"), events.graph("b>c"));

    DataHubPublisher publisher =
        new DataHubPublisher(new Variables(), new MemoryMetadataProvider(), new LogChannel("test"));

    assertNull(publisher.publishDocuments(sink, documents));
    assertEquals(documents, accepted);
  }
}
