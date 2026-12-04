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
package org.apache.hop.pipeline.transforms.janino.scanner;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.file.Path;
import java.util.Collection;
import org.apache.hop.pipeline.transforms.janino.function.JaninoFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ClassLoaderScannerTest {
  @Test
  void findsAnnotatedMethodsInExplodedDirectory(@TempDir Path tempDir) throws Exception {
    Path classesDir = tempDir.resolve("classes");
    FunctionGenerator.writeToDirectory(classesDir);

    try (URLClassLoader cl =
        new URLClassLoader(
            new URL[] {classesDir.toUri().toURL()},
            Thread.currentThread().getContextClassLoader())) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              cl, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(methods.isEmpty(), "Should find @JaninoFunction methods in exploded directory");
      assertTrue(
          methods.stream().anyMatch(m -> "nvl".equals(m.getName())), "Should include nvl method");
    }
  }

  @Test
  void findsAnnotatedMethodsInJar(@TempDir Path tempDir) throws Exception {
    Path jarFile = tempDir.resolve("test-functions.jar");
    FunctionGenerator.writeToJar(jarFile);

    try (URLClassLoader cl =
        new URLClassLoader(
            new URL[] {jarFile.toUri().toURL()}, Thread.currentThread().getContextClassLoader())) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              cl, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(methods.isEmpty(), "Should find @JaninoFunction methods in jar");
      assertTrue(
          methods.stream().anyMatch(m -> "nvl".equals(m.getName())), "Should include nvl method");
    }
  }

  @Test
  void returnsEmptyForPackageWithNoMatchingAnnotation(@TempDir Path tempDir) throws Exception {
    Path classesDir = tempDir.resolve("empty");
    FunctionGenerator.writeToDirectory(classesDir);

    try (URLClassLoader cl =
        new URLClassLoader(
            new URL[] {classesDir.toUri().toURL()},
            Thread.currentThread().getContextClassLoader())) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              cl, "org.apache.hop.pipeline.transforms.janino.scanner", JaninoFunction.class);

      assertTrue(methods.isEmpty(), "Should find no @JaninoFunction when scanning wrong package");
    }
  }

  @Test
  void everyReturnedMethodCarriesTheAnnotation(@TempDir Path tempDir) throws Exception {
    Path classesDir = tempDir.resolve("annotated");
    FunctionGenerator.writeToDirectory(classesDir);

    try (URLClassLoader cl =
        new URLClassLoader(
            new URL[] {classesDir.toUri().toURL()},
            Thread.currentThread().getContextClassLoader())) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              cl, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(methods.isEmpty());
      for (Method m : methods) {
        assertNotNull(
            m.getAnnotation(JaninoFunction.class),
            "Method " + m + " must be annotated with @JaninoFunction");
      }
    }
  }

  @Test
  void findsAnnotatedMethodsInJarProtocolUrl(@TempDir Path tempDir) throws Exception {
    // Regression guard: filtering non-jar:file: URLs must preserve normal jar:file:/...!/ scanning
    Path jarFile = tempDir.resolve("test-functions.jar");
    FunctionGenerator.writeToJar(jarFile);
    URL jarUrl = URI.create("jar:" + jarFile.toUri() + "!/").toURL();

    try (URLClassLoader cl =
        new URLClassLoader(new URL[] {jarUrl}, Thread.currentThread().getContextClassLoader())) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              cl, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(methods.isEmpty(), "Should find @JaninoFunction methods in jar:file: URL");
      assertTrue(
          methods.stream().anyMatch(m -> "nvl".equals(m.getName())), "Should include nvl method");
    }
  }

  @Test
  void skipsSpringBootNestedUrlsFromParentClassLoader(@TempDir Path tempDir) throws Exception {
    // Issue 9836: Spring Boot 3.2+/4.x LaunchedClassLoader exposes jar:nested:...!/ and nested:...
    // parent URLs; xbean JarArchive rejects them, so the scanner must skip them and still discover
    // @JaninoFunction methods from the child plugin jar.
    Path jarFile = tempDir.resolve("test-functions.jar");
    FunctionGenerator.writeToJar(jarFile);

    URLStreamHandler dummyHandler =
        new URLStreamHandler() {
          @Override
          protected URLConnection openConnection(URL url) throws IOException {
            throw new IOException("Unreadable test URL: " + url);
          }
        };
    URL nestedJarUrl =
        URL.of(
            URI.create("jar:nested:/path/to/app.jar/!BOOT-INF/lib/protobuf-java-util.jar!/"),
            dummyHandler);
    URL nestedDirUrl =
        URL.of(URI.create("nested:/path/to/app.jar/!BOOT-INF/classes/"), dummyHandler);

    try (URLClassLoader parent =
            new URLClassLoader(
                new URL[] {nestedJarUrl, nestedDirUrl},
                Thread.currentThread().getContextClassLoader());
        URLClassLoader child = new URLClassLoader(new URL[] {jarFile.toUri().toURL()}, parent)) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              child, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(
          methods.isEmpty(),
          "Should still find @JaninoFunction methods when parent has jar:nested: URLs");
      assertTrue(
          methods.stream().anyMatch(m -> "nvl".equals(m.getName())), "Should include nvl method");
    }
  }

  @Test
  void skipsUnsupportedAndUnreadableUrls(@TempDir Path tempDir) throws Exception {
    // Issue 9836: Non-file jar: URLs (e.g. jar:http: with a registered handler), missing
    // jar:file: URLs, and URLs throwing a RuntimeException during archive resolution must be
    // skipped individually without aborting scanning of valid plugin jars.
    Path jarFile = tempDir.resolve("test-functions.jar");
    FunctionGenerator.writeToJar(jarFile);

    URL httpJarUrl =
        URI.create("jar:http://127.0.0.1" + jarFile.toUri().getRawPath() + "!/").toURL();
    URL missingJarUrl = URI.create("jar:" + tempDir.resolve("missing.jar").toUri() + "!/").toURL();
    URL failingUrl =
        URL.of(
            URI.create("jar:file:///unscannable/entry!/"),
            new URLStreamHandler() {
              @Override
              protected URLConnection openConnection(URL url) throws IOException {
                throw new IOException("Unreadable test URL: " + url);
              }

              @Override
              protected String toExternalForm(URL url) {
                throw new IllegalStateException("Simulated URL failure");
              }
            });

    try (URLClassLoader parent =
            new URLClassLoader(
                new URL[] {httpJarUrl, missingJarUrl, failingUrl},
                Thread.currentThread().getContextClassLoader());
        URLClassLoader child = new URLClassLoader(new URL[] {jarFile.toUri().toURL()}, parent)) {
      ClassLoaderScanner scanner = new ClassLoaderScanner();
      Collection<Method> methods =
          scanner.findMethodsWithAnnotationInPackage(
              child, "org.apache.hop.pipeline.transforms.janino.test", JaninoFunction.class);

      assertFalse(
          methods.isEmpty(),
          "Should still find @JaninoFunction methods when parent has unsupported/unreadable URLs");
      assertTrue(
          methods.stream().anyMatch(m -> "nvl".equals(m.getName())), "Should include nvl method");
    }
  }
}
