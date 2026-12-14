/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.apache.hop.www;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.server.HopServerMeta;
import org.junit.jupiter.api.Test;

class HopServerTest {

  @Test
  void aNewServerReopensAdmissionAfterPreviousShutdown() throws Exception {
    HopEnvironment.init();
    final var previousConfig = HopServerSingleton.getHopServerConfig();
    final var server = new HopServer();
    final var serverMeta = new HopServerMeta("restart", "127.0.0.1", "0", "cluster", "cluster");
    serverMeta.setEnableAuth(false);
    final var config = new HopServerConfig(serverMeta);
    config.setJoining(false);
    server.setConfig(config);
    server.setVariables(new Variables());

    try {
      HopServerSingleton.setServerShuttingDown(true);
      server.runHopServer();
      assertFalse(HopServerSingleton.isServerShuttingDown());
    } finally {
      server.shutdown();
      HopServerSingleton.setServerShuttingDown(false);
      HopServerSingleton.setHopServerConfig(previousConfig);
    }
  }

  @Test
  void logEnabledProjectVariablesFailsWhenProjectNameSetWithoutHome() {
    HopServer hopServer = new HopServer();
    hopServer.setLog(mock(ILogChannel.class));
    IVariables variables = new Variables();
    variables.setVariable("HOP_PROJECT_NAME", "samples");
    hopServer.setVariables(variables);

    HopException thrown = assertThrows(HopException.class, hopServer::logEnabledProjectVariables);
    assertTrue(thrown.getMessage().contains("PROJECT_HOME"));
  }

  @Test
  void logEnabledProjectVariablesAcceptsProjectWithHome() {
    HopServer hopServer = new HopServer();
    ILogChannel log = mock(ILogChannel.class);
    hopServer.setLog(log);
    IVariables variables = new Variables();
    variables.setVariable("HOP_PROJECT_NAME", "samples");
    variables.setVariable("PROJECT_HOME", "/opt/hop/config/projects/samples");
    hopServer.setVariables(variables);

    assertDoesNotThrow(hopServer::logEnabledProjectVariables);
    verify(log).logBasic(contains("PROJECT_HOME=/opt/hop/config/projects/samples"));
  }

  @Test
  void testApplySystemPropertiesPreservesEqualsSignsInValue() {
    String key = "hop.test.connection.url";
    String value = "jdbc:test://localhost/database?user=admin";
    HopServer hopServer = new HopServer();
    hopServer.setSystemProperties(new String[] {key + "=" + value});

    try {
      hopServer.applySystemProperties();

      assertEquals(value, System.getProperty(key));
    } finally {
      System.clearProperty(key);
    }
  }
}
