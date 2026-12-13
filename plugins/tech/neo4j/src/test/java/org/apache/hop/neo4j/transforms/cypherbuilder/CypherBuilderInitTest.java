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
 */
package org.apache.hop.neo4j.transforms.cypherbuilder;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** An empty or unknown connection fails init with a clear message, not a NullPointerException. */
class CypherBuilderInitTest {

  private TransformMockHelper<CypherBuilderMeta, CypherBuilderData> helper;
  private CypherBuilderMeta meta;
  private CypherBuilder cypherBuilder;

  @BeforeAll
  static void beforeAll() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "Cypher builder", CypherBuilderMeta.class, CypherBuilderData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    meta = new CypherBuilderMeta();
    cypherBuilder =
        new CypherBuilder(
            helper.transformMeta,
            meta,
            new CypherBuilderData(),
            0,
            helper.pipelineMeta,
            helper.pipeline);
    cypherBuilder.setMetadataProvider(new MemoryMetadataProvider());
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void emptyConnectionFailsInitWithClearMessage() {
    meta.setConnectionName("");

    assertFalse(cypherBuilder.init());
    assertMessage("Please specify a graph database or Neo4j connection");
  }

  @Test
  void unknownConnectionFailsInitNamingTheConnection() {
    meta.setConnectionName("deleted-connection");

    assertFalse(cypherBuilder.init());
    assertMessage("Unable to find graph database or Neo4j connection 'deleted-connection'");
  }

  private void assertMessage(String expected) {
    ArgumentCaptor<Throwable> cause = ArgumentCaptor.forClass(Throwable.class);
    verify(helper.iLogChannel).logError(anyString(), cause.capture());
    String message = assertInstanceOf(HopException.class, cause.getValue()).getMessage();
    assertTrue(message.contains(expected), message);
  }
}
