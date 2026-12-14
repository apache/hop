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

package org.apache.hop.ui.hopgui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletContextEvent;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.Const;
import org.eclipse.rap.rwt.application.ApplicationRunner;
import org.eclipse.rap.rwt.engine.RWTServletContextListener;
import org.junit.jupiter.api.Test;

class HopWebServletContextListenerTest {

  @Test
  void destroyingTheContextStopsRapAndReturnsToTheContainer() throws Exception {
    // A separate JVM lets the regression fail without terminating the test runner.
    String java =
        Path.of(System.getProperty("java.home"), "bin", Const.isWindows() ? "java.exe" : "java")
            .toString();
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Process process =
        new ProcessBuilder(java, "-cp", classpath, ShutdownProbe.class.getName())
            .redirectErrorStream(true)
            .start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Shutdown probe did not finish");
      String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      assertEquals(0, process.exitValue(), output);
      assertTrue(output.contains("Returned to servlet container"), output);
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  public static class ShutdownProbe {
    public static void main(String[] args) throws Exception {
      HopWebServletContextListener listener = new HopWebServletContextListener();
      ApplicationRunner runner = mock(ApplicationRunner.class);
      // Supply the RAP runner without starting the full Hop Web application.
      Field runnerField = RWTServletContextListener.class.getDeclaredField("applicationRunner");
      runnerField.setAccessible(true);
      runnerField.set(listener, runner);

      listener.contextDestroyed(new ServletContextEvent(mock(ServletContext.class)));

      verify(runner).stop();
      System.out.println("Returned to servlet container");
    }
  }
}
