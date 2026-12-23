/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.run;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

/**
 * Run a pipeline with the Projects plugin but without the GUI libraries inherited by plugin tests.
 */
public final class HeadlessProjectRun {
  private HeadlessProjectRun() {}

  /** Check the effective classpath in the child, including any manifest dependencies. */
  public static void main(final String[] args) throws Exception {
    for (final var resource :
        new String[] {
          "org/apache/hop/ui/core/gui/HopNamespace.class",
          "org/eclipse/swt/widgets/Display.class",
          "org/eclipse/jface/viewers/Viewer.class"
        }) {
      if (ClassLoader.getSystemResource(resource) != null) {
        throw new IllegalStateException("GUI class visible to HopRun: " + resource);
      }
    }
    HopRun.main(args);
  }

  public static String run(final Path work, final String pipeline, final Path... drivers)
      throws Exception {
    final var project = Files.createDirectories(work.resolve("project"));
    Files.writeString(
        project.resolve("project-config.json"),
        """
        {"metadataBaseFolder":"${PROJECT_HOME}/metadata"}
        """);
    final var configs =
        Files.createDirectories(project.resolve("metadata/pipeline-run-configuration"));
    Files.writeString(
        configs.resolve("local.json"),
        """
        {"name":"local","engineRunConfiguration":{"Local":{"safe_mode":false}}}
        """);
    Files.writeString(project.resolve("run.hpl"), pipeline);
    final var output = work.resolve("hop-run.log");
    final var process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-DHOP_CONFIG_FOLDER=" + Files.createDirectory(work.resolve("config")),
                "-DHOP_AUTO_CREATE_CONFIG=Y",
                "-classpath",
                classpath(drivers),
                HeadlessProjectRun.class.getName(),
                "--project-locations",
                "headless=" + project,
                "-j",
                "headless",
                "-f",
                "${PROJECT_HOME}/run.hpl",
                "-r",
                "local",
                "-l",
                "Basic")
            .directory(work.toFile())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      if (!process.waitFor(2, TimeUnit.MINUTES)) {
        fail("HopRun timed out: " + Files.readString(output));
      }
      final var log = Files.readString(output);
      assertEquals(0, process.exitValue(), log);
      // Discovery can log and skip a broken plugin while the pipeline still succeeds.
      assertFalse(
          log.contains("Unexpected error registering")
              || log.contains("NoClassDefFoundError")
              || log.contains("ClassNotFoundException"),
          log);
      return log;
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly().waitFor();
      }
    }
  }

  private static String classpath(final Path[] drivers) {
    final var paths = new StringJoiner(File.pathSeparator);
    for (final var entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      final var path = Path.of(entry).toAbsolutePath();
      final var name = path.getFileName().toString();
      if (name.startsWith("hop-ui-")
          || name.contains("swt")
          || name.contains("jface")
          || path.toString().replace('\\', '/').contains("/ui/target/")) {
        continue;
      }
      paths.add(path.toString());
    }
    for (final var driver : drivers) {
      paths.add(driver.toAbsolutePath().toString());
    }
    return paths.toString();
  }
}
