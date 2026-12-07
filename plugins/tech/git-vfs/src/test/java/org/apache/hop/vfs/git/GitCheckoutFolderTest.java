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
package org.apache.hop.vfs.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.vfs.git.metadata.GitConnection;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The checkout folder of a connection is the cache key, so two connections which would produce
 * different working copies must never land in the same folder, and one connection must always land
 * in the same one.
 */
class GitCheckoutFolderTest {

  @TempDir private java.nio.file.Path cacheRoot;

  @Test
  @DisplayName("The same connection always resolves to the same folder")
  void theSameConnectionResolvesToTheSameFolder() {
    GitCheckout checkout = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    assertEquals(
        checkout.checkoutFolder("https://example.com/hop.git"),
        checkout.checkoutFolder("https://example.com/hop.git"));
  }

  @Test
  @DisplayName("Two connections of two repositories do not share a checkout")
  void twoRepositoriesDoNotShareACheckout() {
    GitCheckout a = new GitCheckout(new Variables(), connection("ops", "main", "/"));
    GitCheckout b = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    assertNotEquals(
        a.checkoutFolder("https://example.com/one.git"),
        b.checkoutFolder("https://example.com/two.git"));
  }

  @Test
  @DisplayName("Two revisions of one repository do not share a checkout")
  void twoRevisionsDoNotShareACheckout() {
    GitCheckout a = new GitCheckout(new Variables(), connection("ops", "main", "/"));
    GitCheckout b = new GitCheckout(new Variables(), connection("ops", "release", "/"));

    assertNotEquals(
        a.checkoutFolder("https://example.com/hop.git"),
        b.checkoutFolder("https://example.com/hop.git"));
  }

  @Test
  @DisplayName("Two base paths of one revision do not share a checkout")
  void twoBasePathsDoNotShareACheckout() {
    GitCheckout a = new GitCheckout(new Variables(), connection("ops", "main", "/workflows"));
    GitCheckout b = new GitCheckout(new Variables(), connection("ops", "main", "/pipelines"));

    assertNotEquals(
        a.checkoutFolder("https://example.com/hop.git"),
        b.checkoutFolder("https://example.com/hop.git"));
  }

  @Test
  @DisplayName("The checkout lives under the folder the connection names")
  void theCheckoutLivesUnderTheConfiguredFolder() {
    GitCheckout checkout = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    assertTrue(
        checkout.checkoutFolder("https://example.com/hop.git").startsWith(cacheRoot.resolve("ops")),
        checkout.checkoutFolder("https://example.com/hop.git").toString());
  }

  @Test
  @DisplayName("A connection name which is a path cannot escape the cache")
  void aConnectionNameCannotEscapeTheCache() {
    // The name of a connection becomes the scheme, so it is whatever the user typed. A name with a
    // path separator in it must not be able to write outside the cache root.
    GitCheckout checkout =
        new GitCheckout(new Variables(), connection("../../escape", "main", "/"));

    java.nio.file.Path resolved =
        checkout.checkoutFolder("https://example.com/hop.git").normalize();

    assertTrue(
        resolved.startsWith(cacheRoot.normalize()),
        "the checkout escaped the cache root: " + resolved);
  }

  @Test
  @DisplayName("The checkout lock is exclusive, and releasing it lets the next caller take it")
  void theCheckoutLockIsExclusive() throws Exception {
    java.nio.file.Path checkout = cacheRoot.resolve("ops/checkout");

    // FileChannel.lock, not a monitor: a second lock in this JVM is rejected while the first is
    // held, and it blocks a second process instead. Releasing it is what lets that process in.
    try (var first = GitCheckout.lockCheckout(checkout)) {
      assertNotNull(first);
      assertThrows(
          OverlappingFileLockException.class,
          () -> {
            try (var second = GitCheckout.lockCheckout(checkout)) {
              assertNotNull(second);
            }
          });
      assertEquals("checkout.lock", GitCheckout.lockFile(checkout).getFileName().toString());
      assertEquals(checkout.getParent(), GitCheckout.lockFile(checkout).getParent());
    }

    try (var again = GitCheckout.lockCheckout(checkout)) {
      assertNotNull(again);
    }
  }

  @Test
  @DisplayName("Deleting a folder removes everything under it, deepest first")
  void deleteTreeRemovesANestedFolder() throws Exception {
    java.nio.file.Path folder = cacheRoot.resolve("tree");
    Files.createDirectories(folder.resolve("a/b/c"));
    Files.createDirectories(folder.resolve("x"));
    Files.writeString(folder.resolve("a/b/c/deep.txt"), "deep");
    Files.writeString(folder.resolve("a/top.txt"), "top");
    Files.writeString(folder.resolve("x/side.txt"), "side");
    java.nio.file.Path sibling = Files.writeString(cacheRoot.resolve("sibling.txt"), "kept");

    GitCheckout.deleteTree(folder);

    assertFalse(Files.exists(folder));
    assertTrue(Files.exists(sibling), "only the folder itself goes");
  }

  @Test
  @DisplayName("Deleting a single file or a missing path works too")
  void deleteTreeOfAFileOrNothing() throws Exception {
    java.nio.file.Path file = Files.writeString(cacheRoot.resolve("single.txt"), "single");

    GitCheckout.deleteTree(file);
    GitCheckout.deleteTree(cacheRoot.resolve("missing"));
    GitCheckout.deleteTree(null);

    assertFalse(Files.exists(file));
  }

  @Test
  @DisplayName("Losing the move to a complete checkout keeps that checkout")
  void losingTheMoveToACompleteCheckoutKeepsIt() throws Exception {
    java.nio.file.Path checkout = cacheRoot.resolve("kept");
    Files.createDirectories(checkout.resolve(".git"));
    Files.writeString(checkout.resolve(GitCheckout.READY_MARKER), "kept-revision");
    Files.writeString(checkout.resolve("workflows.txt"), "original");

    java.nio.file.Path staging = Files.createTempDirectory(cacheRoot, "staging");
    Files.writeString(staging.resolve("workflows.txt"), "replacement");

    GitCheckout git = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    // A non-empty checkout makes the move fail. That is the second process, which got there first.
    assertFalse(git.moveIntoPlace(staging, checkout));

    assertEquals("original", Files.readString(checkout.resolve("workflows.txt")));
    assertEquals("kept-revision", Files.readString(checkout.resolve(GitCheckout.READY_MARKER)));
    assertTrue(
        Files.isDirectory(staging), "the caller drops a staging folder that was not installed");
  }

  @Test
  @DisplayName("An unfinished checkout does not excuse a move that failed")
  void anUnfinishedCheckoutDoesNotExcuseAFailedMove() throws Exception {
    java.nio.file.Path checkout = cacheRoot.resolve("half");
    Files.createDirectories(checkout);
    Files.writeString(checkout.resolve("half.txt"), "half");

    java.nio.file.Path staging = Files.createTempDirectory(cacheRoot, "staging");
    Files.writeString(staging.resolve("full.txt"), "full");

    GitCheckout git = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    assertThrows(IOException.class, () -> git.moveIntoPlace(staging, checkout));
    assertEquals("half", Files.readString(checkout.resolve("half.txt")));
    assertTrue(Files.isDirectory(staging));
  }

  @Test
  @DisplayName("A move into an empty location installs the staging folder")
  void aMoveIntoAnEmptyLocationInstallsTheStagingFolder() throws Exception {
    java.nio.file.Path checkout = cacheRoot.resolve("fresh");
    java.nio.file.Path staging = Files.createTempDirectory(cacheRoot, "staging");
    Files.writeString(staging.resolve("workflows.txt"), "fresh");

    GitCheckout git = new GitCheckout(new Variables(), connection("ops", "main", "/"));

    assertTrue(git.moveIntoPlace(staging, checkout));
    assertEquals("fresh", Files.readString(checkout.resolve("workflows.txt")));
    assertFalse(Files.exists(staging));
  }

  @Test
  @DisplayName("A full SHA-1 or SHA-256 hex string is a commit id, and nothing else is")
  void onlyAFullCommitIdIsACommitId() {
    assertTrue(GitCheckout.looksLikeCommitId("0".repeat(40)));
    assertTrue(GitCheckout.looksLikeCommitId("a1b2c3d4e5f6".repeat(3) + "abcd"));
    assertTrue(GitCheckout.looksLikeCommitId("ab".repeat(32)), "SHA-256 is 64 hex digits");
    org.junit.jupiter.api.Assertions.assertFalse(
        GitCheckout.looksLikeCommitId("main"), "a branch name is not a commit id");
    org.junit.jupiter.api.Assertions.assertFalse(
        GitCheckout.looksLikeCommitId("0".repeat(39)), "39 characters is not a commit id");
    org.junit.jupiter.api.Assertions.assertFalse(
        GitCheckout.looksLikeCommitId("0".repeat(63)), "63 characters is not a commit id");
    org.junit.jupiter.api.Assertions.assertFalse(
        GitCheckout.looksLikeCommitId("z".repeat(40)), "'z' is not a hex digit");
    org.junit.jupiter.api.Assertions.assertFalse(GitCheckout.looksLikeCommitId(null));
  }

  @Test
  @DisplayName("An SSH user is written into an SSH URL which does not name one")
  void anSshUserIsWrittenIntoAnSshUrl() {
    GitConnection connection = connection("ops", "main", "/");
    connection.setAuthType(GitAuthType.DEPLOY_KEY);
    connection.setSshUser("git");

    assertEquals(
        "ssh://git@github.com/apache/hop.git",
        new GitCheckout(new Variables(), connection)
            .transportUrl("ssh://github.com/apache/hop.git"));
  }

  @Test
  @DisplayName("A URL which already names its user is left alone")
  void aUrlWhichNamesItsUserIsLeftAlone() {
    GitConnection connection = connection("ops", "main", "/");
    connection.setAuthType(GitAuthType.DEPLOY_KEY);
    connection.setSshUser("git");

    assertEquals(
        "git@github.com:apache/hop.git",
        new GitCheckout(new Variables(), connection).transportUrl("git@github.com:apache/hop.git"));
  }

  private GitConnection connection(String name, String revision, String basePath) {
    GitConnection connection = new GitConnection();
    connection.setName(name);
    connection.setRepositoryUrl("https://example.com/hop.git");
    connection.setRevision(revision);
    connection.setBasePath(basePath);
    connection.setCacheFolder(cacheRoot.toString());
    return connection;
  }
}
