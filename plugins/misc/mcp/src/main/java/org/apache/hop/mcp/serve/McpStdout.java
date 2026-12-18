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

package org.apache.hop.mcp.serve;

import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.ConsoleAppender;
import org.apache.logging.log4j.core.config.AppenderRef;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;

/**
 * Over STDIO, stdout carries the MCP protocol and nothing else: a log line there breaks the client.
 * {@link #reserve()} hands out stdout and sends everything else that would write to it to stderr:
 * {@code System.out}, Hop's console log writer and the Log4j2 console appenders.
 */
public final class McpStdout {
  private static OutputStream reserved;

  private McpStdout() {}

  /**
   * Take stdout for the protocol. Call it once, before anything that logs.
   *
   * @return the real stdout
   */
  @SuppressWarnings("java:S106") // the point: System.out stops being the console
  public static synchronized OutputStream reserve() {
    if (reserved == null) {
      reserved = new FileOutputStream(FileDescriptor.out);
      PrintStream stderr = HopLogStore.OriginalSystemErr;
      System.setOut(stderr);
      HopLogStore.OriginalSystemOut = stderr;
      moveLog4jConsoleToStderr();
    }
    return reserved;
  }

  /** Replace every Log4j2 console appender that writes to stdout by one that writes to stderr. */
  static void moveLog4jConsoleToStderr() {
    if (!(LogManager.getContext(false) instanceof LoggerContext context)) {
      return;
    }
    Configuration configuration = context.getConfiguration();
    Map<String, Appender> replacements = new HashMap<>();
    for (Appender appender : List.copyOf(configuration.getAppenders().values())) {
      if (appender instanceof ConsoleAppender console
          && console.getTarget() == ConsoleAppender.Target.SYSTEM_OUT) {
        Appender stderr =
            ConsoleAppender.newBuilder()
                .setName(console.getName() + "-stderr")
                .setTarget(ConsoleAppender.Target.SYSTEM_ERR)
                .setLayout(console.getLayout())
                .setFilter(console.getFilter())
                .setConfiguration(configuration)
                .build();
        stderr.start();
        configuration.addAppender(stderr);
        replacements.put(console.getName(), stderr);
      }
    }
    if (replacements.isEmpty()) {
      return;
    }
    Set<LoggerConfig> loggers = new LinkedHashSet<>(configuration.getLoggers().values());
    loggers.add(configuration.getRootLogger());
    for (LoggerConfig logger : loggers) {
      for (String name : List.copyOf(logger.getAppenders().keySet())) {
        Appender stderr = replacements.get(name);
        if (stderr != null) {
          AppenderRef reference =
              logger.getAppenderRefs().stream()
                  .filter(ref -> name.equals(ref.getRef()))
                  .findFirst()
                  .orElse(null);
          logger.removeAppender(name);
          logger.addAppender(
              stderr,
              reference == null ? null : reference.getLevel(),
              reference == null ? null : reference.getFilter());
        }
      }
    }
    context.updateLoggers();
  }
}
