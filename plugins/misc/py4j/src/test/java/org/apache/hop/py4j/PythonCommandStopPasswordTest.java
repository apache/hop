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
 *
 */

package org.apache.hop.py4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import picocli.CommandLine;

/** Runs the command with --gateway-stop-password and stops it the way a Python script does. */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class PythonCommandStopPasswordTest {

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final String PASSWORD = "stop-secret";

  private String platformRuntime;
  private ExecutorService executor;
  private IVariables variables;
  private PythonCommand command;

  @BeforeEach
  void setUp() {
    platformRuntime = System.getProperty(Const.HOP_PLATFORM_RUNTIME);
    executor = Executors.newSingleThreadExecutor();
    variables = new Variables();
    command = new PythonCommand();
  }

  @AfterEach
  void tearDown() {
    // Interrupts a command that is still waiting to be stopped
    executor.shutdownNow();
    if (platformRuntime == null) {
      System.clearProperty(Const.HOP_PLATFORM_RUNTIME);
    } else {
      System.setProperty(Const.HOP_PLATFORM_RUNTIME, platformRuntime);
    }
  }

  @Test
  void plainPasswordStopsTheCommand() throws Exception {
    assertStops(start("--gateway-stop-password", PASSWORD));
  }

  @Test
  void encryptedPasswordStopsTheCommand() throws Exception {
    assertStops(
        start("--gateway-stop-password", Encr.encryptPasswordIfNotUsingVariables(PASSWORD)));
  }

  @Test
  void variableWithEncryptedPasswordStopsTheCommand() throws Exception {
    variables.setVariable("STOP_PASSWORD", Encr.encryptPasswordIfNotUsingVariables(PASSWORD));
    assertStops(start("--gateway-stop-password", "${STOP_PASSWORD}"));
  }

  @Test
  void wrongPasswordLeavesTheCommandRunning() throws Exception {
    Future<Integer> exitCode = start("--gateway-stop-password", PASSWORD);
    assertThrows(HopException.class, () -> command.getPyHop().stopServer("wrong"));
    assertFalse(exitCode.isDone());
    assertStops(exitCode);
  }

  @Test
  void withoutPasswordTheCommandCannotBeStopped() throws Exception {
    Future<Integer> exitCode = start();
    assertThrows(HopException.class, () -> command.getPyHop().stopServer(PASSWORD));
    assertFalse(exitCode.isDone());
  }

  private void assertStops(Future<Integer> exitCode) throws Exception {
    command.getPyHop().stopServer(PASSWORD);
    assertEquals(0, exitCode.get(20, TimeUnit.SECONDS));
  }

  /** Starts the command on a free port and returns once the gateway accepts connections. */
  private Future<Integer> start(String... options) throws Exception {
    CommandLine commandLine = new CommandLine(command);
    command.initialize(commandLine, variables, new MultiMetadataProvider(variables));

    int port = findFreePort();
    String[] args = new String[options.length + 2];
    args[0] = "--gateway-port";
    args[1] = Integer.toString(port);
    System.arraycopy(options, 0, args, 2, options.length);

    Future<Integer> exitCode = executor.submit(() -> commandLine.execute(args));
    while (!isListening(port)) {
      assertFalse(exitCode.isDone(), "The command ended before the gateway was started");
      Thread.sleep(20);
    }
    return exitCode;
  }

  private static int findFreePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      return socket.getLocalPort();
    }
  }

  private static boolean isListening(int port) throws IOException {
    try (Socket ignored = new Socket("127.0.0.1", port)) {
      return true;
    } catch (ConnectException e) {
      return false;
    }
  }
}
