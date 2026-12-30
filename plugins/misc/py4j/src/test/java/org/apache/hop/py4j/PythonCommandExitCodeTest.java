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

package org.apache.hop.py4j;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.InetAddress;
import java.net.ServerSocket;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import picocli.CommandLine;

/**
 * {@code hop python} must exit 1 when the gateway can't start (#10252).
 *
 * <p>The exit code is what picocli {@code execute()} returns, so {@link PythonCommand} has to be a
 * {@link java.util.concurrent.Callable}. A {@link Runnable} that returns is always exit code 0.
 */
@ExtendWith(RestoreHopEnvironmentExtension.class)
class PythonCommandExitCodeTest {

  private static final String LOCALHOST = "127.0.0.1";

  /** A gateway that does start waits for a stop: the timeout turns that into a failure. */
  @Test
  @Timeout(60)
  void portInUseShouldExitOne() throws Exception {
    PythonCommand command = new PythonCommand();
    CommandLine cmd = new CommandLine(command);
    Variables variables = new Variables();
    command.initialize(cmd, variables, new MultiMetadataProvider(variables));

    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName(LOCALHOST))) {
      int exitCode =
          cmd.execute(
              "--gateway-ip-address",
              LOCALHOST,
              "--gateway-port",
              Integer.toString(socket.getLocalPort()));

      assertEquals(1, exitCode);
    }
  }
}
