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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TemplateZipTest {

  @TempDir Path temp;

  private Path zipWith(String... entries) throws Exception {
    Path zip = temp.resolve("t" + System.nanoTime() + ".zip");
    try (OutputStream out = Files.newOutputStream(zip);
        ZipOutputStream zipOut = new ZipOutputStream(out)) {
      for (String entry : entries) {
        zipOut.putNextEntry(new ZipEntry(entry));
        zipOut.write(("content of " + entry).getBytes(StandardCharsets.UTF_8));
        zipOut.closeEntry();
      }
    }
    return zip;
  }

  @ParameterizedTest
  @ValueSource(strings = {"../evil.txt", "a/../../evil.txt", "/etc/evil", "C:/evil", "a\\b.txt"})
  void refusesEntriesThatLeaveTheFolder(String name) throws Exception {
    Path zip = zipWith("template.yaml", name);
    Path target = temp.resolve("out");
    assertThrows(HopException.class, () -> TemplateZip.unzip(zip, target));
    assertFalse(Files.exists(temp.resolve("evil.txt")));
  }

  @Test
  void skipsMacOsMetadata() throws Exception {
    Path zip = zipWith("template.yaml", "__MACOSX/._template.yaml", "a/b.hpl");
    List<String> files = TemplateZip.unzip(zip, temp.resolve("out"));
    assertEquals(List.of("template.yaml", "a/b.hpl"), files);
    assertFalse(Files.exists(temp.resolve("out/__MACOSX")));
  }

  @Test
  void stopsAtTheLimits() throws Exception {
    Path zip = zipWith("a", "b", "c");
    assertThrows(
        HopException.class, () -> TemplateZip.unzip(zip, temp.resolve("o1"), 2, Long.MAX_VALUE));
    assertThrows(HopException.class, () -> TemplateZip.unzip(zip, temp.resolve("o2"), 10, 5));
  }

  @Test
  void zipsTheSameFilesToTheSameBytes() throws Exception {
    Path folder = temp.resolve("src");
    Files.createDirectories(folder.resolve("sub"));
    Files.writeString(folder.resolve("template.yaml"), "id: x");
    Files.writeString(folder.resolve("sub/p.hpl"), "<pipeline/>");
    Path one = temp.resolve("one.zip");
    Path two = temp.resolve("two.zip");
    TemplateZip.zip(folder, List.of("template.yaml", "sub/p.hpl"), one);
    Files.setLastModifiedTime(folder.resolve("sub/p.hpl"), FileTime.fromMillis(12345));
    TemplateZip.zip(folder, List.of("template.yaml", "sub/p.hpl"), two);
    assertArrayEquals(Files.readAllBytes(one), Files.readAllBytes(two));
    assertTrue(TemplateZip.unzip(one, temp.resolve("back")).contains("sub/p.hpl"));
  }
}
