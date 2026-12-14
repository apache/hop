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
package org.apache.hop.maven;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CheckSharedFilesMojoTest {

  @TempDir Path dir;

  @Test
  void partsThatTheWholeContainsPass() throws IOException {
    Path whole =
        zip(
            "all.zip",
            Map.of(
                "lib/core/beam-sdks-java-core-2.78.0.jar", "sdk",
                "plugins/engines/beam/hop-engines-beam-dataflow.jar", "dataflow",
                "plugins/engines/beam/hop-engines-beam.plugin-manifest.json", "{all}"));
    Path part =
        zip(
            "dataflow.zip",
            Map.of(
                "lib/core/beam-sdks-java-core-2.78.0.jar", "sdk",
                "plugins/engines/beam/hop-engines-beam-dataflow.jar", "dataflow",
                "plugins/engines/beam/hop-engines-beam-dataflow.plugin-manifest.json", "{df}"));

    assertTrue(CheckSharedFilesMojo.compare(whole, Map.of("dataflow", part)).isEmpty());
  }

  @Test
  void anotherVersionOrOtherContentFails() throws IOException {
    Path whole =
        zip(
            "all.zip",
            Map.of(
                "lib/core/guava-33.3.1-jre.jar", "guava",
                "plugins/engines/beam/version.xml", "2.21.0"));
    Path part =
        zip(
            "flink.zip",
            Map.of(
                "lib/core/guava-33.1.0-jre.jar", "old guava",
                "plugins/engines/beam/version.xml", "2.20.0"));

    List<String> problems = CheckSharedFilesMojo.compare(whole, Map.of("flink", part));

    assertEquals(2, problems.size(), problems.toString());
    assertTrue(problems.contains("flink: lib/core/guava-33.1.0-jre.jar is not in all.zip"));
    assertTrue(problems.contains("flink: plugins/engines/beam/version.xml has other content"));
  }

  private Path zip(String name, Map<String, String> files) throws IOException {
    Path zip = dir.resolve(name);
    try (OutputStream out = Files.newOutputStream(zip);
        ZipOutputStream zipOut = new ZipOutputStream(out)) {
      for (Map.Entry<String, String> file : files.entrySet()) {
        zipOut.putNextEntry(new ZipEntry(file.getKey()));
        zipOut.write(file.getValue().getBytes(StandardCharsets.UTF_8));
        zipOut.closeEntry();
      }
    }
    return zip;
  }
}
