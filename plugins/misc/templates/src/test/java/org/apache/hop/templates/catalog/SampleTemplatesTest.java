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

package org.apache.hop.templates.catalog;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.engine.TemplateValidator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The sample templates of the source tree validate, so that a pull request that adds a sample with
 * a secret or a variable nothing sets fails here, and not only in the daily integration tests. The
 * samples are merged as the client assembly merges them: those of the static assembly, then those
 * of every plugin.
 */
class SampleTemplatesTest {
  private static final String STATIC_SAMPLES =
      "assemblies/static/src/main/resources/config/projects/samples";
  private static final String PLUGIN_SAMPLES = "src/main/samples";

  @TempDir Path temp;

  @Test
  void everySampleTemplateValidates() throws Exception {
    Path root = sourceRoot();
    assumeTrue(root != null, "not run from the Hop source tree");
    Path samples = temp.resolve("samples");
    copy(root.resolve(STATIC_SAMPLES), samples);
    try (Stream<Path> paths = Files.walk(root.resolve("plugins"))) {
      List<Path> pluginSamples =
          paths
              .filter(Files::isDirectory)
              .filter(p -> p.endsWith(PLUGIN_SAMPLES))
              .filter(p -> !p.toString().contains("/target/"))
              .sorted()
              .toList();
      for (Path pluginSample : pluginSamples) {
        copy(pluginSample, samples);
      }
    }

    List<Path> descriptors;
    try (Stream<Path> paths =
        Files.list(samples.resolve(TemplateCatalogs.SAMPLES_TEMPLATES_FOLDER))) {
      descriptors =
          paths
              .filter(p -> p.toString().endsWith(TemplateCatalogs.SAMPLES_DESCRIPTOR_SUFFIX))
              .sorted()
              .toList();
    }
    assertFalse(descriptors.isEmpty(), "no sample descriptors");
    List<String> errors = new ArrayList<>();
    for (Path descriptor : descriptors) {
      TemplatePackage templatePackage =
          TemplatePackage.fromDescriptor(
              HopVfs.getFileObject(descriptor.toString()),
              HopVfs.getFileObject(samples.toString()));
      TemplateValidator.Result result = TemplateValidator.validate(templatePackage);
      for (String error : result.getErrors()) {
        errors.add(descriptor.getFileName() + ": " + error);
      }
    }
    assertTrue(
        errors.isEmpty(),
        "Run hop template validate on the descriptor, and exclude the sample or fix it:\n"
            + String.join("\n", errors));
  }

  /** The root of the Hop source tree, or null when the tests don't run from it. */
  private static Path sourceRoot() {
    Path folder = Path.of("").toAbsolutePath();
    while (folder != null) {
      if (Files.isDirectory(folder.resolve(STATIC_SAMPLES))
          && Files.isDirectory(folder.resolve("plugins"))) {
        return folder;
      }
      folder = folder.getParent();
    }
    return null;
  }

  private static void copy(Path from, Path to) throws IOException {
    try (Stream<Path> paths = Files.walk(from)) {
      for (Path path : paths.toList()) {
        Path target = to.resolve(from.relativize(path).toString());
        if (Files.isDirectory(path)) {
          Files.createDirectories(target);
        } else {
          Files.copy(path, target, StandardCopyOption.REPLACE_EXISTING);
        }
      }
    }
  }
}
