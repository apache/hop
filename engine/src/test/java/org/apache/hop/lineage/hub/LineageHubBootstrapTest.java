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

package org.apache.hop.lineage.hub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.lineage.LineageVariables;
import org.apache.hop.lineage.xp.LineageHubServerShutdownFlushXp;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LineageHubBootstrapTest {

  @TempDir Path tempDir;

  @Test
  void bootstrapDoesNotCreateTheHubAndPreservesEarlyExitHolds() throws Exception {
    // Other tests may already have used the singleton. Check its first use in a fresh JVM.
    final var output = tempDir.resolve("bootstrap.log");
    final var config = Files.createDirectory(tempDir.resolve("config"));
    final var command =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-DHOP_CONFIG_FOLDER=" + config,
                "-DHOP_AUTO_CREATE_CONFIG=Y",
                "-D" + LineageVariables.HOP_LINEAGE_ENABLED + "=N",
                "-classpath",
                System.getProperty("java.class.path"),
                BootstrapProbe.class.getName())
            .directory(tempDir.toFile())
            .redirectErrorStream(true)
            .redirectOutput(output.toFile());
    command.environment().remove(LineageVariables.HOP_LINEAGE_ENABLED);
    final var process = command.start();
    try {
      assertTrue(
          process.waitFor(90, TimeUnit.SECONDS), () -> "Bootstrap probe timed out: " + output);
      assertEquals(0, process.exitValue(), Files.readString(output));
    } finally {
      process.destroyForcibly();
    }
  }

  public static class BootstrapProbe {

    public static void main(final String[] args) throws Exception {
      final var enabled = LineageVariables.HOP_LINEAGE_ENABLED;
      assertFalse(LineageHubBootstrap.isEnabled());
      assertNull(LineageHub.getInstanceIfPresent());

      System.setProperty(enabled, "Y");
      assertFalse(LineageConfiguration.resolve().isEnabled());
      HopEnvironment.init();
      assertTrue(LineageHubBootstrap.isEnabled(), "Environment init must invalidate the cache");
      assertTrue(LineageConfiguration.resolve().isEnabled());
      assertNull(LineageHub.getInstanceIfPresent());

      new LineageHubServerShutdownFlushXp().callExtensionPoint(null, null, null);
      assertNull(LineageHub.getInstanceIfPresent());

      System.setProperty(enabled, "N");
      HopEnvironment.shutdown();
      assertFalse(LineageHubBootstrap.isEnabled(), "Shutdown must invalidate the cache");
      assertNull(LineageHub.getInstanceIfPresent());

      System.setProperty(enabled, "Y");
      HopEnvironment.reset();
      assertTrue(LineageHubBootstrap.isEnabled(), "Reset must invalidate the cache");
      assertNull(LineageHub.getInstanceIfPresent());

      final var releasedEarly = new CountDownLatch(1);
      final var runOver = new CountDownLatch(1);
      LineageHubBootstrap.holdShutdownOnExit(releasedEarly);
      LineageHubBootstrap.releaseShutdownOnExit(releasedEarly);
      LineageHubBootstrap.holdShutdownOnExit(runOver);
      assertNull(LineageHub.getInstanceIfPresent());

      final var hub = LineageHub.getInstance();
      assertSame(hub, LineageHub.getInstance());
      assertSame(hub, LineageHub.getInstanceIfPresent());

      final var exit = new Thread(hub::shutdownOnExit, "bootstrap-test-exit");
      exit.setDaemon(true);
      exit.start();
      try {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (exit.isAlive()
            && exit.getState() != Thread.State.WAITING
            && System.nanoTime() < deadline) {
          Thread.sleep(10);
        }
        assertEquals(Thread.State.WAITING, exit.getState(), "Exit must wait for the early hold");
        runOver.countDown();
        exit.join(5_000);
        assertFalse(exit.isAlive(), "A hold released before creation must not delay exit");
      } finally {
        runOver.countDown();
        releasedEarly.countDown();
        LineageHubBootstrap.releaseShutdownOnExit(runOver);
      }
    }
  }
}
