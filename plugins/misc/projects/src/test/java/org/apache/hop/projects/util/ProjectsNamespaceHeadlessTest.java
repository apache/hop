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

package org.apache.hop.projects.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopRuntimeException;
import org.junit.jupiter.api.Test;

class ProjectsNamespaceHeadlessTest {

  @Test
  void setsSwitchesAndClearsNamespaceWithoutUiClasses() throws Exception {
    final var previousRuntime = System.clearProperty(Const.HOP_PLATFORM_RUNTIME);
    try (final var loader = withoutUi()) {
      final var facade = loader.loadClass(ProjectsNamespace.class.getName());
      final var get = facade.getMethod("getNamespace");
      final var set = facade.getMethod("setNamespace", String.class);
      final var unset = loader.loadClass(HopRuntimeException.class.getName());
      assertEquals(
          unset,
          assertThrows(InvocationTargetException.class, () -> get.invoke(null))
              .getCause()
              .getClass());
      set.invoke(null, "first-project");
      assertEquals("first-project", get.invoke(null));
      set.invoke(null, "second-project");
      assertEquals("second-project", get.invoke(null));
      set.invoke(null, (Object) null);
      assertEquals(
          unset,
          assertThrows(InvocationTargetException.class, () -> get.invoke(null))
              .getCause()
              .getClass());
    } finally {
      if (previousRuntime != null) {
        System.setProperty(Const.HOP_PLATFORM_RUNTIME, previousRuntime);
      }
    }
  }

  private static URLClassLoader withoutUi() throws Exception {
    final List<URL> classpath = new ArrayList<>();
    final var pathSeparator = System.getProperty("path.separator");
    for (final String entry : System.getProperty("java.class.path").split(pathSeparator)) {
      classpath.add(Path.of(entry).toUri().toURL());
    }
    return new URLClassLoader(classpath.toArray(new URL[0]), ClassLoader.getPlatformClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (name.startsWith("org.apache.hop.ui.")
            || name.startsWith("org.eclipse.swt.")
            || name.startsWith("org.eclipse.jface.")) {
          throw new AssertionError("Unexpected UI class load: " + name);
        }
        return super.loadClass(name, resolve);
      }
    };
  }
}
