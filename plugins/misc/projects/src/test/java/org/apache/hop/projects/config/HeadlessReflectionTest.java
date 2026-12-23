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

package org.apache.hop.projects.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Map;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.ConfigPluginType;
import org.apache.hop.hop.Hop;
import org.apache.hop.ui.hopgui.perspective.configuration.tabs.ConfigPluginOptionsTab;
import org.apache.hop.ui.testing.WithoutSwt;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/** Exercises the projects configuration options on a headless installation. */
class HeadlessReflectionTest {

  @Test
  void reflectsWithoutSwt() throws Exception {
    WithoutSwt.assertReflects(ProjectsConfigOptionPlugin.class);
  }

  @Test
  void discoversProjectsConfigOptionsWithoutHopUi() throws Exception {
    final var urls = new ArrayList<URL>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      urls.add(new File(entry).toURI().toURL());
    }
    urls.remove(ConfigPluginOptionsTab.class.getProtectionDomain().getCodeSource().getLocation());
    try (var loader =
        new URLClassLoader(urls.toArray(URL[]::new), ClassLoader.getPlatformClassLoader())) {
      assertThrows(
          ClassNotFoundException.class,
          () -> loader.loadClass(ConfigPluginOptionsTab.class.getName()));
      final var pluginType = loader.loadClass(ConfigPluginType.class.getName());
      pluginType
          .getMethod("searchPlugins")
          .invoke(pluginType.getMethod("getInstance").invoke(null));

      final var commandLine = loader.loadClass(CommandLine.class.getName());
      final var commandSpec = loader.loadClass(CommandLine.Model.CommandSpec.class.getName());
      final var command =
          commandLine
              .getConstructor(Object.class)
              .newInstance(commandSpec.getMethod("create").invoke(null));
      loader
          .loadClass(Hop.class.getName())
          .getMethod("addMixinPlugins", commandLine, String.class)
          .invoke(null, command, ConfigPlugin.CATEGORY_CONFIG);

      final var mixins = (Map<?, ?>) commandLine.getMethod("getMixins").invoke(command);
      final var projects = mixins.get("ProjectsConfigOptionPlugin");
      assertNotNull(projects);
      commandLine
          .getMethod("parseArgs", String[].class)
          .invoke(command, (Object) new String[] {"--default-project=example"});
      assertEquals("example", projects.getClass().getMethod("getDefaultProject").invoke(projects));
    }
  }
}
