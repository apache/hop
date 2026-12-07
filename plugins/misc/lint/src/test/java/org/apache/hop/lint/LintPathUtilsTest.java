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
package org.apache.hop.lint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.nio.file.Paths;
import org.junit.jupiter.api.Test;

public class LintPathUtilsTest {

  @Test
  void toLocalPathReadsAFileUriAsThePathItPointsTo() {
    Path path = Paths.get("/tmp/my project/a.hpl").toAbsolutePath();
    assertEquals(path, LintPathUtils.toLocalPath(path.toUri().toString()));
    assertEquals(path, LintPathUtils.toLocalPath(path.toString()));
  }

  @Test
  void toLocalPathKeepsAMetadataLabelRelative() {
    Path path = LintPathUtils.toLocalPath("connection: prod");
    assertFalse(path != null && path.isAbsolute(), String.valueOf(path));
  }

  @Test
  void toLocalPathHasNoPathForOtherFileSystems() {
    assertNull(LintPathUtils.toLocalPath("s3://bucket/a.hpl"));
    assertNull(LintPathUtils.toLocalPath(""));
  }

  @Test
  void pathsMatchForSameLocalPath() {
    assertTrue(LintPathUtils.pathsMatch("/tmp/project/foo.hpl", "/tmp/project/foo.hpl"));
  }

  @Test
  void pathsMatchForFileUriAndLocalPath() {
    assertTrue(LintPathUtils.pathsMatch("file:///tmp/project/foo.hpl", "/tmp/project/foo.hpl"));
  }

  @Test
  void pathsDoNotMatchDifferentFiles() {
    assertFalse(LintPathUtils.pathsMatch("/tmp/project/foo.hpl", "/tmp/project/bar.hpl"));
  }

  @Test
  void normalizedPathsMatchIgnoresCase() {
    assertTrue(LintPathUtils.normalizedPathsMatch("/tmp/project/Foo.hpl", "/tmp/project/foo.hpl"));
  }

  @Test
  void normalizedPathsDoNotMatchDifferentFiles() {
    assertFalse(LintPathUtils.normalizedPathsMatch("/tmp/project/foo.hpl", "/tmp/project/bar.hpl"));
  }

  @Test
  void normalizedPathsDoNotMatchWhenEmpty() {
    assertFalse(LintPathUtils.normalizedPathsMatch("", ""));
    assertFalse(LintPathUtils.normalizedPathsMatch(null, "/tmp/project/foo.hpl"));
  }

  /** It compares strings and resolves nothing, so a URI only matches once it is normalized. */
  @Test
  void normalizedPathsMatchDoesNotResolveUris() {
    assertFalse(
        LintPathUtils.normalizedPathsMatch("file:///tmp/project/foo.hpl", "/tmp/project/foo.hpl"));
    assertTrue(
        LintPathUtils.normalizedPathsMatch(
            LintPathUtils.normalizePath("file:///tmp/project/foo.hpl"),
            LintPathUtils.normalizePath("/tmp/project/foo.hpl")));
  }

  @Test
  void resolveExplorerFilePathUsesFullHopFilePath() {
    String fullPath = "/tmp/project/pipelines/extract.hpl";
    assertTrue(
        LintPathUtils.pathsMatch(
            fullPath, LintPathUtils.resolveExplorerFilePath(fullPath, "extract.hpl")));
  }

  @Test
  void resolveExplorerFilePathJoinsFolderAndName() {
    assertTrue(
        LintPathUtils.pathsMatch(
            "/tmp/project/pipelines/extract.hpl",
            LintPathUtils.resolveExplorerFilePath("/tmp/project/pipelines/", "extract.hpl")));
  }
}
