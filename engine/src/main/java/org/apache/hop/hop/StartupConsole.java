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

package org.apache.hop.hop;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import org.apache.hop.core.logging.HopLogStore;

/**
 * Holds what Hop writes to stdout while it starts, until the command line is parsed and the command
 * is known. Most commands then get it on stdout, as if it had never been held. A command that uses
 * stdout for its own data, such as an MCP server over STDIO, gets it on stderr instead, and so does
 * everything written to stdout after it.
 */
final class StartupConsole extends OutputStream {
  private final PrintStream stdout;
  private final PrintStream stderr;
  private final ByteArrayOutputStream held = new ByteArrayOutputStream();
  private PrintStream target;
  private PrintStream heldOut;

  StartupConsole(PrintStream stdout, PrintStream stderr) {
    this.stdout = stdout;
    this.stderr = stderr;
  }

  /**
   * Start holding: {@code System.out} and Hop's console log writer write here until {@link
   * #release(boolean)}.
   *
   * @return the console to release once the command is known
   */
  @SuppressWarnings("java:S106") // the point: stdout is held while Hop starts
  static StartupConsole hold() {
    StartupConsole console = new StartupConsole(System.out, System.err);
    console.heldOut = new PrintStream(console, true, System.out.charset());
    System.setOut(console.heldOut);
    HopLogStore.OriginalSystemOut = console.heldOut;
    return console;
  }

  /**
   * Release to stdout, if that didn't happen yet, and put back the stdout that {@link #hold()}
   * replaced, where nothing else replaced it since. For a process that runs several hop commands.
   */
  @SuppressWarnings("java:S106")
  synchronized void end() {
    release(false);
    if (heldOut != null) {
      if (System.out == heldOut) {
        System.setOut(stdout);
      }
      if (HopLogStore.OriginalSystemOut == heldOut) {
        HopLogStore.OriginalSystemOut = stdout;
      }
    }
  }

  /**
   * Write what was held, and what comes after, to stdout or to stderr. Only the first call counts.
   *
   * @param toStderr true for a command that uses stdout for its own data
   */
  synchronized void release(boolean toStderr) {
    if (target != null) {
      return;
    }
    target = toStderr ? stderr : stdout;
    target.write(held.toByteArray(), 0, held.size());
    target.flush();
    held.reset();
  }

  @Override
  public synchronized void write(int b) {
    if (target == null) {
      held.write(b);
    } else {
      target.write(b);
    }
  }

  @Override
  public synchronized void write(byte[] bytes, int offset, int length) {
    if (target == null) {
      held.write(bytes, offset, length);
    } else {
      target.write(bytes, offset, length);
    }
  }

  @Override
  public synchronized void flush() {
    if (target != null) {
      target.flush();
    }
  }
}
