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
package org.apache.hop.core.plugins;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The launchers start Java with class data sharing: the first run of a tool writes the classes it
 * loaded to an archive, and the next runs take them from there. Plugin classes have to be the same
 * in both, so this starts Java twice: the first run alone never shows a difference.
 */
class HopURLClassLoaderClassCacheTest {

  @Test
  void aPluginClassKeepsItsNestedClassesInTheNextRun(@TempDir Path folder) throws Exception {
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assumeTrue(compiler != null, "needs a JDK to build the plugin class");
    Path source = folder.resolve("Outer.java");
    Files.writeString(
        source, "package sample; public class Outer { public static class Nested {} }");
    assertEquals(0, compiler.run(null, null, null, "-d", folder.toString(), source.toString()));
    Path pluginJar = folder.resolve("plugin.jar");
    writeJar(pluginJar, folder.toUri().toURL(), "sample/Outer.class", "sample/Outer$Nested.class");

    // Java only archives the classes of a class path with jars
    Path hopJar = folder.resolve("hop.jar");
    String loader = HopURLClassLoader.class.getName().replace('.', '/') + ".class";
    String tool = Tool.class.getName().replace('.', '/') + ".class";
    writeJar(hopJar, null, loader, tool);

    Path archive = folder.resolve("tool.jsa");
    String first = run(folder, "-XX:ArchiveClassesAtExit=" + archive, hopJar, pluginJar);
    assumeTrue(Files.exists(archive), "this Java doesn't write an archive: " + first);
    String second = run(folder, "-XX:SharedArchiveFile=" + archive, hopJar, pluginJar);

    assertEquals("[class sample.Outer$Nested]", first);
    assertEquals(first, second, "the nested classes in the run that uses the archive");
  }

  /** Stands for a Hop tool that asks a plugin class for its nested classes. */
  static class Tool {
    public static void main(String[] args) throws Exception {
      URL[] jars = {Path.of(args[0]).toUri().toURL()};
      try (HopURLClassLoader loader = new HopURLClassLoader(jars, Tool.class.getClassLoader())) {
        Class<?> outer = loader.loadClass("sample.Outer");
        System.out.println(Arrays.toString(outer.getDeclaredClasses()));
      }
    }
  }

  private static String run(Path folder, String archiveOption, Path hopJar, Path pluginJar)
      throws Exception {
    Path output = folder.resolve("output.txt");
    List<String> command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                archiveOption,
                "-Xlog:disable",
                "-cp",
                hopJar.toString(),
                Tool.class.getName(),
                pluginJar.toString()));
    ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
    // Options for the JVM of this test, such as an agent, change what the JVM archives
    builder.environment().keySet().removeAll(List.of("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS"));
    Process process = builder.redirectOutput(output.toFile()).start();
    assertTrue(process.waitFor(60, TimeUnit.SECONDS), "Java didn't finish");
    return Files.readString(output).trim();
  }

  /** Puts classes in a jar, from a folder or, without one, from the class path of this test. */
  private static void writeJar(Path jar, URL folder, String... names) throws IOException {
    try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
      for (String name : names) {
        URL url =
            folder == null
                ? HopURLClassLoaderClassCacheTest.class.getClassLoader().getResource(name)
                : new URL(folder, name);
        out.putNextEntry(new JarEntry(name));
        try (InputStream in = url.openStream()) {
          in.transferTo(out);
        }
        out.closeEntry();
      }
    }
  }
}
