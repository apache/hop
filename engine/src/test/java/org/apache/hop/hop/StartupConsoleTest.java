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

package org.apache.hop.hop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

class StartupConsoleTest {
  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();
  private final StartupConsole console =
      new StartupConsole(
          new PrintStream(out, true, StandardCharsets.UTF_8),
          new PrintStream(err, true, StandardCharsets.UTF_8));

  private void write(String text) {
    console.write(text.getBytes(StandardCharsets.UTF_8), 0, text.length());
  }

  @Test
  void heldLinesGoToStdoutForMostCommands() {
    write("starting\n");
    assertEquals("", out.toString(StandardCharsets.UTF_8));

    console.release(false);
    write("running\n");
    // Only the first release counts
    console.release(true);
    write("done\n");

    assertEquals("starting\nrunning\ndone\n", out.toString(StandardCharsets.UTF_8));
    assertEquals("", err.toString(StandardCharsets.UTF_8));
  }

  @Test
  void heldLinesGoToStderrForACommandThatReservesStdout() {
    write("starting\n");
    console.release(true);
    write("running\n");

    assertEquals("", out.toString(StandardCharsets.UTF_8));
    assertEquals("starting\nrunning\n", err.toString(StandardCharsets.UTF_8));
  }

  @Command(
      name = "root",
      subcommands = {Plain.class, Serving.class})
  static class Root {}

  @Command(name = "plain")
  static class Plain implements IHopCommand {
    @Override
    public void initialize(
        CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
        throws HopException {
      // nothing to set up
    }
  }

  @Command(name = "serving")
  static class Serving extends Plain {
    @Parameters(index = "0")
    String action;

    @Override
    public boolean isStdoutReserved() {
      return "serve".equals(action);
    }
  }

  @Test
  void theParsedCommandSaysWhetherItReservesStdout() {
    assertTrue(Hop.isStdoutReserved(new CommandLine(new Root()).parseArgs("serving", "serve")));
    assertFalse(Hop.isStdoutReserved(new CommandLine(new Root()).parseArgs("serving", "harvest")));
    assertFalse(Hop.isStdoutReserved(new CommandLine(new Root()).parseArgs("plain")));
    assertFalse(Hop.isStdoutReserved(new CommandLine(new Root()).parseArgs()));
  }
}
