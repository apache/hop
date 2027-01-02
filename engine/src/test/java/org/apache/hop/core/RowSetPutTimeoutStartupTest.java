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

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RowSetPutTimeoutStartupTest {

  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({", , 15, 50", "50, 37, 50, 50", "0, 37, 0, 0", ", 50, 50, 50", ", 0, 0, 0"})
  void normalStartupUsesTheRowSetDefaultsOrExplicitOverride(
      final String property, final String configValue, final int adaptive, final int plain)
      throws Exception {
    final var config = Files.createDirectory(directory.resolve("config"));
    if (configValue != null) {
      Files.writeString(
          config.resolve(Const.HOP_CONFIG),
          """
          {"variables": [{"name": "%s", "value": "%s"}]}
          """
              .formatted(Const.HOP_ROWSET_PUT_TIMEOUT, configValue));
    }
    final var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-DHOP_CONFIG_FOLDER=" + config,
                "-DHOP_AUDIT_FOLDER=" + directory.resolve("audit")));
    if (property != null) {
      command.add("-D" + Const.HOP_ROWSET_PUT_TIMEOUT + "=" + property);
    }
    command.addAll(
        List.of(
            "-cp",
            System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
            StartupProbe.class.getName(),
            Integer.toString(adaptive),
            Integer.toString(plain)));
    final var output = directory.resolve("startup.log");
    final var builder =
        new ProcessBuilder(command)
            .directory(directory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile());
    builder
        .environment()
        .keySet()
        .removeAll(
            List.of(
                Const.HOP_ROWSET_PUT_TIMEOUT,
                "JAVA_TOOL_OPTIONS",
                "JDK_JAVA_OPTIONS",
                "_JAVA_OPTIONS"));
    final var process = builder.start();
    try {
      assertTrue(process.waitFor(90, TimeUnit.SECONDS), "Hop startup probe timed out");
      assertEquals(0, process.exitValue(), Files.readString(output));
    } finally {
      process.destroyForcibly();
    }
  }

  public static class StartupProbe {

    public static void main(final String[] args) throws Exception {
      HopEnvironment.init();
      // Check the configured waits without depending on the JVM's scheduling or park accuracy.
      final var adaptive = Integer.parseInt(args[0]);
      final var plain = Integer.parseInt(args[1]);
      final var limits = new AdaptiveRowSet.Limits(2, 0, 0, 50);
      for (final boolean lockFree : new boolean[] {false, true}) {
        final var queue = new AdaptiveRowSet(2, lockFree, ".", limits);
        try {
          assertEquals(adaptive, timeoutPut(queue), "adaptive (lock-free: " + lockFree + ")");
        } finally {
          queue.close();
        }
      }
      assertEquals(plain, timeoutPut(new BlockingRowSet(2)), "plain blocking");
      assertEquals(plain, new LockFreeRowSet(2).timeoutPut, "plain lock-free");
    }

    private static int timeoutPut(final IRowSet rowSet) throws ReflectiveOperationException {
      final var field = rowSet.getClass().getDeclaredField("timeoutPut");
      field.setAccessible(true);
      return field.getInt(rowSet);
    }
  }
}
