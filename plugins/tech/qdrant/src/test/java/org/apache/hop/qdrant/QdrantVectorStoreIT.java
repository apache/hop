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

package org.apache.hop.qdrant;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorStoreConformance;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/** The vector store conformance tests against a real Qdrant server. */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class QdrantVectorStoreIT extends VectorStoreConformance {
  private static final AtomicInteger COUNTER = new AtomicInteger();
  private static final IVariables variables = Variables.getADefaultVariableSpace();
  private static GenericContainer<?> qdrant;
  private static QdrantVectorStore vectorStore;

  @BeforeAll
  static void setUp() throws Exception {
    HopClientEnvironment.init();
    assumeTrue(
        DockerClientFactory.instance().isDockerAvailable(),
        "Docker is required for QdrantVectorStoreIT");
    qdrant =
        new GenericContainer<>(DockerImageName.parse("qdrant/qdrant:v1.20.2"))
            .withExposedPorts(6333)
            .waitingFor(Wait.forHttp("/readyz").forPort(6333))
            .withStartupTimeout(Duration.ofMinutes(3));
    try {
      qdrant.start();
    } catch (Exception e) {
      abort("Qdrant container did not become ready: " + e.getMessage());
    }
    vectorStore = new QdrantVectorStore();
    vectorStore.setHostname(qdrant.getHost());
    vectorStore.setPort(Integer.toString(qdrant.getMappedPort(6333)));
  }

  @AfterAll
  static void tearDown() {
    if (qdrant != null) {
      qdrant.stop();
    }
  }

  @Override
  protected IVectorStoreConnection connect() throws HopException {
    return vectorStore.connect(LogChannel.GENERAL, variables, null, "qdrant");
  }

  @Override
  protected String newCollectionName(String prefix) {
    return "it_" + prefix + "_" + COUNTER.incrementAndGet();
  }

  @Test
  void testConnection() throws Exception {
    assertTrue(vectorStore.test(variables, null, "qdrant").startsWith("http://"));
  }
}
