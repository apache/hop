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
 *
 */

package org.apache.hop.git.model;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.git.model.revision.ObjectRevision;
import org.apache.hop.git.provider.GitConnection;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.eclipse.jgit.api.CreateBranchCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.RemoteAddCommand;
import org.eclipse.jgit.api.Status;
import org.eclipse.jgit.api.StatusCommand;
import org.eclipse.jgit.api.errors.JGitInternalException;
import org.eclipse.jgit.api.errors.TransportException;
import org.eclipse.jgit.diff.DiffEntry.ChangeType;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.junit.RepositoryTestCase;
import org.eclipse.jgit.lib.ConfigConstants;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.RefUpdate;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.lib.RepositoryState;
import org.eclipse.jgit.lib.StoredConfig;
import org.eclipse.jgit.merge.MergeStrategy;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevTree;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class UIGitTest extends RepositoryTestCase {
  private Git git;
  private UIGit uiGit;
  private final Map<String, GitConnection> gitConnections = new HashMap<>();
  Repository db2;

  /** UIGit logs what it can't read to the Hop log, which needs the log store. */
  @BeforeClass
  public static void setUpLogStore() throws Exception {
    HopLogStore.init();
    // Git connections decrypt their passwords
    if (!HopClientEnvironment.isInitialized()) {
      HopClientEnvironment.init();
    }
  }

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    git = new Git(db);
    uiGit = spy(new UIGit());
    doNothing().when(uiGit).showMessageBox(anyString(), anyString());
    doNothing().when(uiGit).showStatusMessage(anyString());
    doNothing().when(uiGit).showError(anyString(), any());
    doNothing().when(uiGit).showError(anyString(), any(), any());
    doNothing().when(uiGit).showAuthenticationError(any());
    // The metadata of whoever runs the tests is not read
    gitConnections.clear();
    uiGit.setCredentials(new GitCredentials(gitConnections::get, Variables::new));
    uiGit.setGit(git);
    uiGit.setDirectory(git.getRepository().getDirectory().getParent());

    // create another repository
    db2 = createWorkRepository();
  }

  @Override
  @After
  public void tearDown() throws Exception {
    this.db.close();
    if (!System.getProperty("os.name").contains("Windows")) {
      super.tearDown();
    } else {
      int lastBackslashIndex = uiGit.getDirectory().lastIndexOf('\\');
      String updatedPath = uiGit.getDirectory().substring(0, lastBackslashIndex);

      File f = new File(updatedPath);
      FileUtils.forceDeleteOnExit(f);
    }
    db2.close();
  }

  @Test
  public void testGetBranch() {
    assertEquals("master", uiGit.getBranch());
  }

  @Test
  public void testGetBranches() throws Exception {
    initialCommit();

    assertEquals(Constants.MASTER, uiGit.getLocalBranches().get(0));
  }

  @Test
  public void testAddRemoveRemote() throws Exception {
    URIish uri = new URIish(db2.getDirectory().toURI().toURL().toString());
    uiGit.addRemote(uri.toString());
    assertEquals(uri.toString(), uiGit.getRemote());

    uiGit.removeRemote();
    // assert that there are no remotes left
    assertTrue(RemoteConfig.getAllRemoteConfigs(db.getConfig()).isEmpty());
  }

  private RemoteConfig setupRemote() throws Exception {
    URIish uri = new URIish(db2.getDirectory().toURI().toURL());
    RemoteAddCommand cmd = git.remoteAdd();
    cmd.setName(Constants.DEFAULT_REMOTE_NAME);
    cmd.setUri(uri);
    return cmd.call();
  }

  @Test
  public void testCommit() throws Exception {
    assertFalse(uiGit.hasStagedFiles());

    writeTrashFile("Test.txt", "Hello world");
    uiGit.add("Test.txt");
    PersonIdent author = new PersonIdent("author", "author@example.com");
    String message = "Initial commit";

    assertTrue(uiGit.hasStagedFiles());

    uiGit.commit(author.toExternalString(), message);
    String commitId = uiGit.getCommitId(Constants.HEAD);

    assertTrue(uiGit.isClean());
    assertTrue(author.toExternalString().contains(uiGit.getAuthorName(commitId)));
    assertEquals(message, uiGit.getCommitMessage(commitId));

    // Test commit with amend flag
    String amendedMessage = "Initial commit (amended)";

    uiGit.commit(author.toExternalString(), amendedMessage, true);
    String amendedCommitId = uiGit.getCommitId(Constants.HEAD);

    assertEquals(amendedMessage, uiGit.getCommitMessage(amendedCommitId));
    List<ObjectRevision> revisions = uiGit.getRevisions();
    assertEquals(revisions.size(), 1L);
  }

  @Test
  public void shouldNotCommitWhenAuthorNameMalformed() throws Exception {
    writeTrashFile("Test.txt", "Hello world");
    uiGit.add("Test.txt");

    assertThrows(NullPointerException.class, () -> uiGit.commit("random author", "Initial commit"));
  }

  @Test
  public void testGetRevisions() throws Exception {
    initialCommit();
    List<ObjectRevision> revisions = uiGit.getRevisions();
    assertEquals(1, revisions.size());
  }

  @Test
  public void testGetUnstagedAndStagedObjects() throws Exception {
    // Create files
    File a = writeTrashFile("a.hpl", "1234567");
    File b = writeTrashFile("b.hwf", "content");
    File c = writeTrashFile("c.hwf", "abcdefg");

    // Test for unstaged
    List<UIFile> unStagedObjects = uiGit.getUnstagedFiles();
    assertEquals(3, unStagedObjects.size());
    assertTrue(unStagedObjects.stream().anyMatch(obj -> obj.getName().equals("a.hpl")));

    // Test for staged
    git.add().addFilepattern(".").call();
    List<UIFile> stagedObjects = uiGit.getStagedFiles();
    assertEquals(3, stagedObjects.size());
    assertTrue(stagedObjects.stream().anyMatch(obj -> obj.getName().equals("a.hpl")));

    // Make a commit
    RevCommit commit = git.commit().setMessage("initial commit").call();
    stagedObjects = uiGit.getStagedFiles(commit.getId().name() + "~", commit.getId().name());
    assertEquals(3, stagedObjects.size());
    assertTrue(stagedObjects.stream().anyMatch(obj -> obj.getName().equals("b.hwf")));

    // Change
    a.renameTo(new File(git.getRepository().getWorkTree(), "a2.hpl"));
    b.delete();
    FileUtils.writeStringToFile(c, "A change", StandardCharsets.UTF_8);

    // Test for unstaged
    unStagedObjects = uiGit.getUnstagedFiles();
    assertEquals(
        ChangeType.DELETE,
        unStagedObjects.stream()
            .filter(obj -> obj.getName().equals("b.hwf"))
            .findFirst()
            .get()
            .getChangeType());

    // Test for staged
    git.add().addFilepattern(".").call();
    git.rm().addFilepattern(a.getName()).call();
    git.rm().addFilepattern(b.getName()).call();
    stagedObjects = uiGit.getStagedFiles();
    assertEquals(4, stagedObjects.size());
    assertEquals(
        ChangeType.DELETE,
        stagedObjects.stream()
            .filter(obj -> obj.getName().equals("b.hwf"))
            .findFirst()
            .get()
            .getChangeType());
    assertEquals(
        ChangeType.ADD,
        stagedObjects.stream()
            .filter(obj -> obj.getName().equals("a2.hpl"))
            .findFirst()
            .get()
            .getChangeType());
    assertEquals(
        ChangeType.MODIFY,
        stagedObjects.stream()
            .filter(obj -> obj.getName().equals("c.hwf"))
            .findFirst()
            .get()
            .getChangeType());
  }

  @Test
  public void testPull() throws Exception {
    // source: db2, target: db
    setupRemote();
    Git git2 = new Git(db2);

    // put some file in the source repo and sync
    File sourceFile = new File(db2.getWorkTree(), "SomeFile.txt");
    FileUtils.writeStringToFile(sourceFile, "Hello world", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Initial commit for source").call();
    git.pull().call();

    // change the source file
    FileUtils.writeStringToFile(sourceFile, "Another change", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Some change in remote").call();
    git2.close();

    assertTrue(uiGit.pull());
  }

  @Test
  public void testPullFromConfiguredUpstreamWithDifferentName() throws Exception {
    setupRemote();
    Git git2 = new Git(db2);

    File sourceFile = new File(db2.getWorkTree(), "SomeFile.txt");
    FileUtils.writeStringToFile(sourceFile, "Initial content", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Initial commit").call();

    git.fetch().call();
    git.checkout()
        .setCreateBranch(true)
        .setName("local-feature")
        .setStartPoint("origin/master")
        .setUpstreamMode(CreateBranchCommand.SetupUpstreamMode.TRACK)
        .call();

    FileUtils.writeStringToFile(sourceFile, "Updated content", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Update remote branch").call();

    assertTrue(uiGit.pull());
    assertEquals(
        "Updated content",
        FileUtils.readFileToString(
            new File(db.getWorkTree(), "SomeFile.txt"), StandardCharsets.UTF_8));

    git2.close();
  }

  @Test
  public void testPullFetchesConfiguredRemote() throws Exception {
    setupRemote();
    URIish uri = new URIish(db2.getDirectory().toURI().toURL());
    git.remoteAdd().setName("upstream").setUri(uri).call();
    Git git2 = new Git(db2);

    File sourceFile = new File(db2.getWorkTree(), "SomeFile.txt");
    FileUtils.writeStringToFile(sourceFile, "Initial content", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Initial commit").call();

    git.fetch().setRemote("upstream").call();
    git.checkout()
        .setCreateBranch(true)
        .setName("local-feature")
        .setStartPoint("upstream/master")
        .setUpstreamMode(CreateBranchCommand.SetupUpstreamMode.TRACK)
        .call();

    FileUtils.writeStringToFile(sourceFile, "Updated content", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Update upstream branch").call();

    assertTrue(uiGit.pull());
    assertEquals(
        "Updated content",
        FileUtils.readFileToString(
            new File(db.getWorkTree(), "SomeFile.txt"), StandardCharsets.UTF_8));

    git2.close();
  }

  @Test
  public void testPullReportsConfiguredUpstreamMissingWhenFetchRefspecDoesNotMatch()
      throws Exception {
    setupRemote();
    Git git2 = new Git(db2);

    FileUtils.writeStringToFile(
        new File(db2.getWorkTree(), "SomeFile.txt"), "Initial content", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Initial commit").call();

    git.fetch().call();
    git.checkout()
        .setCreateBranch(true)
        .setName("local-feature")
        .setStartPoint("origin/master")
        .setUpstreamMode(CreateBranchCommand.SetupUpstreamMode.TRACK)
        .call();
    RefUpdate localTrackingBranch = db.updateRef("refs/remotes/origin/local-feature");
    localTrackingBranch.setNewObjectId(db.resolve(Constants.HEAD));
    localTrackingBranch.update();

    db.getConfig()
        .setString(
            ConfigConstants.CONFIG_REMOTE_SECTION,
            Constants.DEFAULT_REMOTE_NAME,
            "fetch",
            "+refs/heads/master:refs/remotes/origin/master");
    db.getConfig()
        .setString(
            ConfigConstants.CONFIG_BRANCH_SECTION,
            "local-feature",
            ConfigConstants.CONFIG_KEY_MERGE,
            "refs/heads/remote-feature");
    db.getConfig().save();

    HopException exception = assertThrows(HopException.class, uiGit::pull);

    assertTrue(
        exception
            .getMessage()
            .contains("configured upstream branch 'origin/remote-feature' does not exist"));
    assertNull(exception.getCause());

    git2.close();
  }

  @Test
  public void testPullFromLocalUpstreamDoesNotRequireRemote() throws Exception {
    initialCommit();
    git.checkout().setCreateBranch(true).setName("source").call();
    writeTrashFile("SomeFile.txt", "Local upstream content");
    git.add().addFilepattern("SomeFile.txt").call();
    git.commit().setMessage("Update local upstream").call();
    git.checkout().setName("master").call();

    db.getConfig()
        .setString(
            ConfigConstants.CONFIG_BRANCH_SECTION,
            "master",
            ConfigConstants.CONFIG_KEY_REMOTE,
            ".");
    db.getConfig()
        .setString(
            ConfigConstants.CONFIG_BRANCH_SECTION,
            "master",
            ConfigConstants.CONFIG_KEY_MERGE,
            "refs/heads/source");
    db.getConfig().save();

    assertTrue(uiGit.pull());
    assertEquals(
        "Local upstream content",
        FileUtils.readFileToString(
            new File(db.getWorkTree(), "SomeFile.txt"), StandardCharsets.UTF_8));
  }

  @Test
  public void testPullFromDetachedHeadReportsClearError() throws Exception {
    setupRemote();
    initialCommit();
    git.checkout().setName(db.resolve(Constants.HEAD).name()).call();

    HopException exception = assertThrows(HopException.class, uiGit::pull);

    assertTrue(exception.getMessage().contains("not on a branch"));
    assertNull(exception.getCause());
  }

  @Test
  public void testPullWithoutUpstreamReportsClearError() throws Exception {
    setupRemote();
    initialCommit();

    HopException exception = assertThrows(HopException.class, uiGit::pull);

    assertTrue(exception.getMessage().contains("no upstream branch configured for 'master'"));
    assertTrue(exception.getMessage().contains("'origin/master' does not exist"));
    assertNull(exception.getCause());
  }

  @Test
  public void testPullMerge() throws Exception {
    // source: db2, target: db
    setupRemote();
    Git git2 = new Git(db2);

    // put some file in the source repo and sync
    File sourceFile = new File(db2.getWorkTree(), "SomeFile.txt");
    FileUtils.writeStringToFile(sourceFile, "Hello world", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Initial commit for source").call();
    git.pull().call();

    // change the source file
    FileUtils.writeStringToFile(sourceFile, "Another change", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Some change in remote").call();

    File targetFile = new File(db.getWorkTree(), "OtherFile.txt");
    FileUtils.writeStringToFile(targetFile, "Unconflicting change", StandardCharsets.UTF_8);
    git.add().addFilepattern("OtherFile.txt").call();
    git.commit().setMessage("Unconflicting change in local").call();

    assertTrue(uiGit.pull());

    //  Change at local
    targetFile = new File(db.getWorkTree(), "SomeFile.txt");
    FileUtils.writeStringToFile(targetFile, "Another change\nChange A", StandardCharsets.UTF_8);
    git.add().addFilepattern("SomeFile.txt").call();
    git.commit().setMessage("Change A at local").call();

    //  Change the source file in a way that conflicts with the change at local
    FileUtils.writeStringToFile(sourceFile, "Another change\nChange B", StandardCharsets.UTF_8);
    git2.add().addFilepattern("SomeFile.txt").call();
    git2.commit().setMessage("Change B at remote").call();

    uiGit.pull();

    // Cannot commit b/c of unresolved conflicts
    assertFalse(uiGit.hasStagedFiles());

    // Accept ours
    uiGit.add("SomeFile.txt.ours");
    assertTrue(uiGit.hasStagedFiles());
    git.commit().setMessage("Merged").call();
    git2.close();
  }

  /**
   * A push says what it did, in the status bar: which branch went to which remote, and that there
   * was nothing to push when the remote already had it. Both used to read "Success".
   */
  @Test
  public void testPushReportsWhatWasPushed() throws Exception {
    URIish uri = new URIish(db2.getDirectory().toURI().toURL());
    git.remoteAdd().setName(Constants.DEFAULT_REMOTE_NAME).setUri(uri).call();
    git.commit().setMessage("initial commit").call();

    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);

    assertTrue(uiGit.push(VCS.TYPE_BRANCH, Constants.MASTER));
    assertTrue(uiGit.push(VCS.TYPE_BRANCH, Constants.MASTER));

    verify(uiGit, times(2)).showStatusMessage(message.capture());
    verify(uiGit, never()).showMessageBox(anyString(), anyString());

    assertEquals("Branch 'master' was pushed. Remote: " + uri, message.getAllValues().get(0));
    assertEquals(
        "Branch 'master' is already up to date on the remote. Remote: " + uri,
        message.getAllValues().get(1));
  }

  @Test
  public void testPush() throws Exception {
    // Set remote
    Git git2 = new Git(db2);
    UIGit uiGit2 = new UIGit();
    uiGit2.setGit(git2);
    URIish uri = new URIish(db2.getDirectory().toURI().toURL());
    RemoteAddCommand cmd = git.remoteAdd();
    cmd.setName(Constants.DEFAULT_REMOTE_NAME);
    cmd.setUri(uri);
    cmd.call();

    assertTrue(uiGit.hasRemote());

    // create some refs via commits and tag
    RevCommit commit = git.commit().setMessage("initial commit").call();
    Ref tagRef = git.tag().setName("tag").call();

    try {
      db2.resolve(commit.getId().getName() + "^{commit}");
      fail("id shouldn't exist yet");
    } catch (MissingObjectException e) {
      // we should get here
    }

    boolean success = uiGit.push();
    assertTrue(success);
    assertEquals(commit.getId(), db2.resolve(commit.getId().getName() + "^{commit}"));
    assertEquals(tagRef.getObjectId(), db2.resolve(tagRef.getObjectId().getName()));

    // Push a tag
    EnterSelectionDialog esd = mock(EnterSelectionDialog.class);
    doReturn("tag").when(esd).open();
    doReturn(esd).when(uiGit).getEnterSelectionDialog(any(), anyString(), anyString());
    uiGit.push(VCS.TYPE_TAG);
    assertTrue(success);
    assertTrue(uiGit2.getTags().contains("tag"));

    // Another commit and push a branch again
    writeTrashFile("Test2.txt", "Hello world");
    git.add().addFilepattern("Test2.txt").call();
    commit = git.commit().setMessage("second commit").call();
    doReturn(Constants.MASTER).when(esd).open();
    uiGit.push(VCS.TYPE_BRANCH);
    assertTrue(success);
    assertEquals(commit.getId(), db2.resolve(commit.getId().getName() + "^{commit}"));

    assertEquals("refs/remotes/origin/master", uiGit.getExpandedName("origin/master", "branch"));
  }

  @Test
  public void testPushAndDeleteTagByName() throws Exception {
    // Set remote
    Git git2 = new Git(db2);
    UIGit uiGit2 = new UIGit();
    uiGit2.setGit(git2);
    setupRemote();

    git.commit().setMessage("initial commit").call();
    git.tag().setName("v1").call();

    // Push the tag itself, a default push doesn't include tags
    assertTrue(uiGit.push());
    assertFalse(uiGit2.getTags().contains("v1"));

    assertTrue(uiGit.push(VCS.TYPE_TAG, "v1"));
    assertTrue(uiGit2.getTags().contains("v1"));

    // Delete the tag on the remote
    assertTrue(uiGit.deleteRemoteTag("v1"));
    assertFalse(uiGit2.getTags().contains("v1"));

    // Deleting a tag that is already gone on the remote is not an error
    assertTrue(uiGit.deleteRemoteTag("v1"));

    // The name is known, so no selection dialog is opened
    verify(uiGit, never()).getEnterSelectionDialog(any(), anyString(), anyString());
    git2.close();
  }

  @Test
  public void testDeleteRemoteBranch() throws Exception {
    Git git2 = new Git(db2);
    UIGit uiGit2 = new UIGit();
    uiGit2.setGit(git2);
    setupRemote();

    git.commit().setMessage("initial commit").call();
    git.branchCreate().setName("feature/test").call();

    // A branch name with a slash in it: the remote is origin, the branch is feature/test
    assertTrue(uiGit.push(VCS.TYPE_BRANCH, "feature/test"));
    git.fetch().call();
    assertTrue(uiGit2.getLocalBranches().contains("feature/test"));
    assertNotNull(db.findRef("refs/remotes/origin/feature/test"));

    assertTrue(uiGit.deleteRemoteBranch("refs/remotes/origin/feature/test"));
    assertFalse(uiGit2.getLocalBranches().contains("feature/test"));

    // The tracking ref is removed as well, deleting on the remote doesn't prune it
    assertNull(db.findRef("refs/remotes/origin/feature/test"));

    git2.close();
  }

  @Test
  public void testDeleteRemoteBranchWithoutRemote() throws Exception {
    git.commit().setMessage("initial commit").call();

    assertThrows(HopException.class, () -> uiGit.deleteRemoteBranch("refs/remotes/origin/feature"));
  }

  @Test
  public void testRenameRemoteBranch() throws Exception {
    Git git2 = new Git(db2);
    UIGit uiGit2 = new UIGit();
    uiGit2.setGit(git2);
    setupRemote();

    RevCommit commit = git.commit().setMessage("initial commit").call();
    git.branchCreate().setName("old").call();
    assertTrue(uiGit.push(VCS.TYPE_BRANCH, "old"));
    git.fetch().call();

    assertTrue(uiGit.renameRemoteBranch("refs/remotes/origin/old", "new"));

    // The branch is created under its new name and removed under the old one, pointing at the
    // same commit
    assertTrue(uiGit2.getLocalBranches().contains("new"));
    assertFalse(uiGit2.getLocalBranches().contains("old"));
    assertEquals(commit.getId(), db2.resolve("refs/heads/new"));

    // The tracking refs follow along, without needing a fetch
    assertNull(db.findRef("refs/remotes/origin/old"));
    assertNotNull(db.findRef("refs/remotes/origin/new"));

    git2.close();
  }

  @Test
  public void testIsRemoteHead() throws Exception {
    setupRemote();

    git.commit().setMessage("initial commit").call();
    git.branchCreate().setName("feature").call();
    assertTrue(uiGit.push(VCS.TYPE_BRANCH, "feature"));
    git.fetch().call();

    // Without a remote HEAD there is nothing to protect
    assertFalse(uiGit.isRemoteHead("refs/remotes/origin/feature"));

    db.updateRef("refs/remotes/origin/HEAD").link("refs/remotes/origin/feature");
    assertTrue(uiGit.isRemoteHead("refs/remotes/origin/feature"));

    // Local branches and tags are never a remote HEAD
    assertFalse(uiGit.isRemoteHead("refs/heads/master"));
  }

  @Test
  public void testShouldPushOnlyToOrigin() throws Exception {
    // origin for db2
    URIish uri = new URIish(db2.getDirectory().toURI().toURL());
    RemoteAddCommand cmd = git.remoteAdd();
    cmd.setName(Constants.DEFAULT_REMOTE_NAME);
    cmd.setUri(uri);
    cmd.call();

    // upstream for db3
    Repository db3 = createWorkRepository();
    uri = new URIish(db3.getDirectory().toURI().toURL());
    cmd = git.remoteAdd();
    cmd.setName("upstream");
    cmd.setUri(uri);
    cmd.call();

    // create some refs via commits and tag
    RevCommit commit = git.commit().setMessage("initial commit").call();
    Ref tagRef = git.tag().setName("tag").call();

    try {
      db3.resolve(commit.getId().getName() + "^{commit}");
      fail("id shouldn't exist yet");
    } catch (MissingObjectException e) {
      // we should get here
    }

    uiGit.push();

    assertThrows(
        MissingObjectException.class, () -> db3.resolve(commit.getId().getName() + "^{commit}"));

    db3.resolve(tagRef.getObjectId().getName());
  }

  @Test
  public void testDiff() throws Exception {
    File file = writeTrashFile("Test.txt", "Hello world");

    String diff = uiGit.diff(VCS.INDEX, uiGit.getShortenedName(VCS.WORKINGTREE), "Test.txt");
    assertTrue(diff.contains("+Hello world"));

    git.add().addFilepattern("Test.txt").call();
    RevCommit commit1 = git.commit().setMessage("initial commit").call();

    // git show the first commit
    diff = uiGit.diff(null, commit1.getName(), "Test.txt");
    assertTrue(diff.contains("+Hello world"));

    // abbreviated commit id should work
    String diff2 = uiGit.diff(null, uiGit.getShortenedName(commit1.getName()), "Test.txt");
    assertEquals(diff, diff2);

    // Add another line
    FileUtils.writeStringToFile(file, "second commit", StandardCharsets.UTF_8);
    git.add().addFilepattern("Test.txt").call();
    RevCommit commit2 = git.commit().setMessage("second commit").call();

    diff = uiGit.diff(commit1.getName(), VCS.WORKINGTREE);
    assertTrue(diff.contains("-Hello world"));
    assertTrue(diff.contains("+second commit"));
    diff = uiGit.diff(commit1.getName(), commit2.getName());
    assertTrue(diff.contains("+second commit"));
  }

  @Test
  public void testOpen() throws Exception {
    RevCommit commit = initialCommit();

    InputStream inputStream = uiGit.open("Test.txt", commit.getName());
    StringWriter writer = new StringWriter();
    IOUtils.copy(inputStream, writer, StandardCharsets.UTF_8);
    assertEquals("Hello world", writer.toString());
    inputStream.close();
    writer.close();

    inputStream = uiGit.open("Test.txt", VCS.WORKINGTREE);
    writer = new StringWriter();
    IOUtils.copy(inputStream, writer, StandardCharsets.UTF_8);
    assertEquals("Hello world", writer.toString());
    inputStream.close();
    writer.close();
  }

  @Test
  public void testOpenFileAddedByLaterCommit() throws Exception {
    RevCommit commit = initialCommit();
    writeTrashFile("Added.txt", "Added");
    git.add().addFilepattern("Added.txt").call();
    git.commit().setMessage("add a file").call();

    assertNull(uiGit.open("Added.txt", commit.getName()));
  }

  @Test
  public void testCheckout() throws Exception {
    initialCommit();

    git.branchCreate().setName("develop").call();
    uiGit.checkout(uiGit.getExpandedName("master", VCS.TYPE_BRANCH));
    assertEquals("master", uiGit.getBranch());
    uiGit.checkout(uiGit.getExpandedName("develop", VCS.TYPE_BRANCH));
    assertEquals("develop", uiGit.getBranch());
  }

  @Test
  public void testRevertPath() throws Exception {
    // commit something
    File file = writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("initial commit").call();

    // Add some change
    FileUtils.writeStringToFile(file, "Change", StandardCharsets.UTF_8);
    assertEquals("Change", FileUtils.readFileToString(file, StandardCharsets.UTF_8));

    uiGit.revertPath(file.getName());
    assertEquals("Hello world", FileUtils.readFileToString(file, StandardCharsets.UTF_8));
  }

  /**
   * Restore is git restore --staged --worktree: a staged edit and an edit made after it are both
   * thrown away. The commit perspective and the file explorer promise exactly that.
   */
  @Test
  public void testRevertPathThrowsAwayStagedAndUnstagedChanges() throws Exception {
    File file = writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("initial commit").call();

    FileUtils.writeStringToFile(file, "Staged change", StandardCharsets.UTF_8);
    git.add().addFilepattern("Test.txt").call();
    FileUtils.writeStringToFile(file, "Unstaged change on top", StandardCharsets.UTF_8);

    uiGit.revertPath("Test.txt");

    assertEquals("Hello world", FileUtils.readFileToString(file, StandardCharsets.UTF_8));
    assertTrue(git.status().call().isClean());
  }

  @Test
  public void testRevertPathOnlyUnstagesAddedFile() throws Exception {
    initialCommit();

    // A new file which was staged with "add"
    File file = writeTrashFile("New.txt", "Hello world");
    git.add().addFilepattern("New.txt").call();
    assertTrue(git.status().call().getAdded().contains("New.txt"));

    uiGit.revertPath("New.txt");

    // The file is unstaged but is still on disk with its content intact
    assertTrue(file.exists());
    assertEquals("Hello world", FileUtils.readFileToString(file, StandardCharsets.UTF_8));
    Status status = git.status().call();
    assertTrue(status.getAdded().isEmpty());
    assertTrue(status.getUntracked().contains("New.txt"));
  }

  @Test
  public void testRevertPathKeepsUntrackedFile() throws Exception {
    initialCommit();

    File file = writeTrashFile("Untracked.txt", "Hello world");

    uiGit.revertPath("Untracked.txt");

    assertTrue(file.exists());
    assertEquals("Hello world", FileUtils.readFileToString(file, StandardCharsets.UTF_8));
    assertTrue(git.status().call().getUntracked().contains("Untracked.txt"));
  }

  @Test
  public void testRevertPathRestoresDeletedFile() throws Exception {
    File file = writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("initial commit").call();

    assertTrue(file.delete());

    uiGit.revertPath("Test.txt");

    assertTrue(file.exists());
    assertEquals("Hello world", FileUtils.readFileToString(file, StandardCharsets.UTF_8));
  }

  @Test
  public void testGetNewRevertPathFiles() throws Exception {
    File tracked = writeTrashFile("folder/Tracked.txt", "Hello world");
    git.add().addFilepattern("folder/Tracked.txt").call();
    git.commit().setMessage("initial commit").call();

    FileUtils.writeStringToFile(tracked, "Change", StandardCharsets.UTF_8);
    writeTrashFile("folder/Untracked.txt", "Untracked");
    writeTrashFile("folder/Added.txt", "Added");
    git.add().addFilepattern("folder/Added.txt").call();

    Set<String> newFiles = uiGit.getNewRevertPathFiles("folder");

    assertEquals(2, newFiles.size());
    assertTrue(newFiles.contains("folder/Untracked.txt"));
    assertTrue(newFiles.contains("folder/Added.txt"));
  }

  @Test
  public void testModifiedFilesAreUnstagedUntilTheyAreAdded() throws Exception {
    File file = writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("initial commit").call();

    // A change in the working tree is not staged, only "git add" stages it
    FileUtils.writeStringToFile(file, "Change", StandardCharsets.UTF_8);

    List<UIFile> unstaged = uiGit.getUnstagedFiles();
    assertEquals(1, unstaged.size());
    assertEquals("Test.txt", unstaged.get(0).getName());
    assertEquals(ChangeType.MODIFY, unstaged.get(0).getChangeType());
    assertFalse(unstaged.get(0).isStaged());
    assertTrue(uiGit.getStagedFiles().isEmpty());

    uiGit.add("Test.txt");

    List<UIFile> staged = uiGit.getStagedFiles();
    assertEquals(1, staged.size());
    assertEquals("Test.txt", staged.get(0).getName());
    assertEquals(ChangeType.MODIFY, staged.get(0).getChangeType());
    assertTrue(staged.get(0).isStaged());
    assertTrue(uiGit.getUnstagedFiles().isEmpty());
  }

  @Test
  public void testGetUntrackedPathFiles() throws Exception {
    File tracked = writeTrashFile("folder/Tracked.txt", "Hello world");
    writeTrashFile("folder/Ignored.txt", "Ignored");
    writeTrashFile(".gitignore", "Ignored.txt");
    git.add().addFilepattern("folder/Tracked.txt").addFilepattern(".gitignore").call();
    git.commit().setMessage("initial commit").call();

    FileUtils.writeStringToFile(tracked, "Change", StandardCharsets.UTF_8);
    writeTrashFile("folder/Untracked.txt", "Untracked");
    writeTrashFile("folder/Added.txt", "Added");
    git.add().addFilepattern("folder/Added.txt").call();
    writeTrashFile("outside/Other.txt", "Outside the folder");

    // Only the untracked file: not the tracked, added, ignored or out of scope ones
    assertEquals(List.of("folder/Untracked.txt"), uiGit.getUntrackedPathFiles("folder"));

    // A single file works as well, as does the whole repository
    assertEquals(
        List.of("folder/Untracked.txt"), uiGit.getUntrackedPathFiles("folder/Untracked.txt"));
    assertTrue(uiGit.getUntrackedPathFiles("folder/Tracked.txt").isEmpty());
    assertEquals(
        List.of("folder/Untracked.txt", "outside/Other.txt"), uiGit.getUntrackedPathFiles(null));
  }

  @Test
  public void testCleanPathsOnlyRemovesUntrackedFiles() throws Exception {
    File tracked = writeTrashFile("folder/Tracked.txt", "Hello world");
    git.add().addFilepattern("folder/Tracked.txt").call();
    git.commit().setMessage("initial commit").call();
    FileUtils.writeStringToFile(tracked, "Change", StandardCharsets.UTF_8);

    File untracked = writeTrashFile("folder/Untracked.txt", "Untracked");
    File nested = writeTrashFile("folder/new-folder/Nested.txt", "Nested");

    uiGit.cleanPaths(
        List.of("folder/Untracked.txt", "folder/new-folder/Nested.txt", "folder/Tracked.txt"));

    // Untracked files are removed, along with the folder they left behind empty
    assertFalse(untracked.exists());
    assertFalse(nested.exists());
    assertFalse(nested.getParentFile().exists());

    // A tracked file is never removed by a clean, even when it's passed in
    assertTrue(tracked.exists());
    assertEquals("Change", FileUtils.readFileToString(tracked, StandardCharsets.UTF_8));
  }

  @Test
  public void testCleanPathsWithoutPathsDoesNotRemoveAnything() throws Exception {
    initialCommit();
    File untracked = writeTrashFile("Untracked.txt", "Untracked");

    uiGit.cleanPaths(List.of());
    uiGit.cleanPaths(null);

    assertTrue(untracked.exists());
  }

  @Test
  public void testCreateDeleteBranchTag() throws Exception {
    initialCommit();

    // create a tag
    uiGit.createTag("test");
    List<String> tags = uiGit.getTags();
    assertTrue(tags.contains("test"));

    // create a branch (and checkout that branch)
    uiGit.createBranch("test");
    List<String> branches = uiGit.getLocalBranches();
    assertTrue(branches.contains("test"));
    assertEquals("test", uiGit.getBranch());

    // Checkout master
    uiGit.checkout(Constants.MASTER);

    // delete the branch
    uiGit.deleteBranch("test", true);
    branches = uiGit.getLocalBranches();
    assertEquals(1, branches.size());
    assertFalse(branches.contains("test"));

    uiGit.checkout(uiGit.getExpandedName("test", VCS.TYPE_TAG));
    assertTrue(uiGit.getBranch().contains(Constants.HEAD));

    // delete the tag
    uiGit.deleteTag("test");
    tags = uiGit.getTags();
    assertEquals(0, tags.size());
    assertFalse(tags.contains("test"));
  }

  @Test
  public void testMergeAnnotatedTagWithConflict() throws Exception {
    initialCommit();
    git.checkout().setCreateBranch(true).setName("feature").call();
    writeTrashFile("Test.txt", "Change on feature");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("Change on feature").call();
    git.tag().setName("v1").setAnnotated(true).setMessage("Version 1").call();
    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Change on master");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("Change on master").call();

    // The merge conflicts, so it is not reported as merged: the .theirs copy comes from the tag
    // and no error dialog is shown
    assertFalse(uiGit.mergeBranch("v1", MergeStrategy.RECURSIVE));
    assertEquals("Change on feature", read(new File(db.getWorkTree(), "Test.txt.theirs")));
    verify(uiGit, never())
        .showError(eq(BaseMessages.getString(UIGit.PKG, UIGit.CONST_DIALOG_ERROR)), any());
    verify(uiGit, never()).showError(anyString(), any(), any());
  }

  /**
   * A file changed on one branch and deleted on the other is a conflict in which one side has no
   * content. The merge used to end in a NullPointerException on the copy of that side.
   */
  @Test
  public void testMergeWithAFileDeletedOnTheOtherBranch() throws Exception {
    initialCommit();
    git.checkout().setCreateBranch(true).setName("feature").call();
    git.rm().addFilepattern("Test.txt").call();
    git.commit().setMessage("Delete on feature").call();
    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Change on master");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("Change on master").call();

    assertFalse(uiGit.mergeBranch("feature", MergeStrategy.RECURSIVE));

    assertEquals(RepositoryState.MERGING, uiGit.getRepositoryState());
    assertEquals("Change on master", read(new File(db.getWorkTree(), "Test.txt.ours")));
    assertFalse(new File(db.getWorkTree(), "Test.txt.theirs").exists());
  }

  @Test
  public void testUnstageFilesWithResetPath() throws Exception {
    initialCommit();

    // Stage a change to a tracked file and a brand new file
    writeTrashFile("Test.txt", "Changed");
    uiGit.add("Test.txt");
    writeTrashFile("New.txt", "New file");
    uiGit.add("New.txt");
    assertEquals(2, uiGit.getStagedFiles().size());

    for (UIFile file : uiGit.getStagedFiles()) {
      uiGit.resetPath(file.getName());
    }

    // Nothing staged anymore, but both changes are still there
    assertTrue(uiGit.getStagedFiles().isEmpty());
    assertEquals(2, uiGit.getUnstagedFiles().size());
    assertEquals("Changed", read(new File(db.getWorkTree(), "Test.txt")));
  }

  @Test
  public void testUntrackedAndModifiedFileFlags() throws Exception {
    initialCommit();

    // A file git doesn't know about yet and a change to a file it does know about
    writeTrashFile("New.txt", "New file");
    writeTrashFile("Test.txt", "Changed");

    List<UIFile> unstagedFiles = uiGit.getUnstagedFiles();
    UIFile untracked = findFile(unstagedFiles, "New.txt");
    UIFile modified = findFile(unstagedFiles, "Test.txt");

    // The commit perspective tells both apart by change type to decide what it offers for the
    // next commit: an unstaged ADD is a file git doesn't track yet, which is never checked for you
    assertEquals(ChangeType.ADD, untracked.getChangeType());
    assertFalse(untracked.isStaged());
    assertEquals(ChangeType.MODIFY, modified.getChangeType());
    assertFalse(modified.isStaged());

    // Once added, the same new file is staged
    uiGit.add("New.txt");
    UIFile staged = findFile(uiGit.getStagedFiles(), "New.txt");
    assertEquals(ChangeType.ADD, staged.getChangeType());
    assertTrue(staged.isStaged());
  }

  private UIFile findFile(List<UIFile> files, String name) {
    return files.stream()
        .filter(file -> file.getName().equals(name))
        .findFirst()
        .orElseThrow(() -> new AssertionError("File '" + name + "' not found"));
  }

  @Test
  public void testIgnoreRulesMatchedWithoutRegardToCase() throws Exception {
    initialCommit();

    // A rule in lower case, folders on disk in another case: git catches these when it is told the
    // file system doesn't care about case, JGit doesn't
    writeTrashFile(".gitignore", "output/\n*.LOG\n");
    writeTrashFile("Output/generated.txt", "generated");
    writeTrashFile("Deep/OUTPUT/generated.txt", "generated");
    writeTrashFile("run.Log", "log");
    writeTrashFile("keep.txt", "keep");

    // Case sensitive, the way git behaves on Linux: JGit is right, nothing is filtered
    List<String> unstaged = getUnstagedFileNames();
    assertTrue(unstaged.contains("Output/generated.txt"));
    assertTrue(unstaged.contains("run.Log"));

    db.getConfig()
        .setBoolean(
            ConfigConstants.CONFIG_CORE_SECTION,
            null,
            CaseInsensitiveIgnores.CONFIG_KEY_IGNORECASE,
            true);
    db.getConfig().save();

    unstaged = getUnstagedFileNames();
    assertTrue(unstaged.contains("keep.txt"));
    assertFalse(unstaged.contains("Output/generated.txt"));
    assertFalse(unstaged.contains("Deep/OUTPUT/generated.txt"));
    assertFalse(unstaged.contains("run.Log"));

    // What is kept out of the unstaged files is reported as ignored instead
    Set<String> ignored = uiGit.getIgnored(null);
    assertTrue(ignored.contains("Output/generated.txt"));
    assertTrue(ignored.contains("run.Log"));
    assertFalse(ignored.contains("keep.txt"));
  }

  @Test
  public void testIgnoreRuleCanBeNegatedWithoutRegardToCase() throws Exception {
    initialCommit();

    writeTrashFile(".gitignore", "output/\n!Output/keep.txt\n");
    writeTrashFile("output/keep.txt", "keep");
    writeTrashFile("output/generated.txt", "generated");

    db.getConfig()
        .setBoolean(
            ConfigConstants.CONFIG_CORE_SECTION,
            null,
            CaseInsensitiveIgnores.CONFIG_KEY_IGNORECASE,
            true);
    db.getConfig().save();

    // git never descends into an ignored folder, so the negated file stays ignored as well
    List<String> unstaged = getUnstagedFileNames();
    assertFalse(unstaged.contains("output/keep.txt"));
    assertFalse(unstaged.contains("output/generated.txt"));
  }

  @Test
  public void testCleanLeavesFilesIgnoredWithoutRegardToCase() throws Exception {
    initialCommit();

    writeTrashFile(".gitignore", "output/\n");
    File ignored = writeTrashFile("logging/Output/results.csv", "ignored");
    File untracked = writeTrashFile("logging/untracked-test.txt", "untracked");

    db.getConfig()
        .setBoolean(
            ConfigConstants.CONFIG_CORE_SECTION,
            null,
            CaseInsensitiveIgnores.CONFIG_KEY_IGNORECASE,
            true);
    db.getConfig().save();

    // git ignores "Output/" through the "output/" rule, so a clean doesn't offer it
    assertEquals(List.of("logging/untracked-test.txt"), uiGit.getUntrackedPathFiles("logging"));

    // Nor does it remove it when it's passed in anyway
    uiGit.cleanPaths(List.of("logging/Output/results.csv", "logging/untracked-test.txt"));
    assertTrue(ignored.exists());
    assertFalse(untracked.exists());
  }

  private List<String> getUnstagedFileNames() {
    return uiGit.getUnstagedFiles().stream().map(UIFile::getName).toList();
  }

  private static List<String> sortedNames(List<UIFile> files) {
    return files.stream().map(UIFile::getName).sorted().toList();
  }

  @Test
  public void testFileStatusReportsWhatTheSeparateCallsReport() throws Exception {
    initialCommit();

    writeTrashFile(".gitignore", "*.log\n");
    writeTrashFile("Staged.txt", "staged");
    uiGit.add("Staged.txt");
    writeTrashFile("Test.txt", "Changed");
    writeTrashFile("New.txt", "New file");
    writeTrashFile("run.log", "log");

    UIGit.FileStatus status = uiGit.getFileStatus(null);

    assertEquals(sortedNames(uiGit.getStagedFiles()), sortedNames(status.staged()));
    assertEquals(sortedNames(uiGit.getUnstagedFiles()), sortedNames(status.unstaged()));
    assertEquals(uiGit.getIgnored(null), status.ignored());

    assertEquals(List.of("Staged.txt"), sortedNames(status.staged()));
    assertTrue(sortedNames(status.unstaged()).containsAll(List.of("New.txt", "Test.txt")));
    assertTrue(status.ignored().contains("run.log"));
  }

  @Test
  public void testFileStatusOfOneFile() throws Exception {
    initialCommit();

    writeTrashFile("Test.txt", "Changed");
    writeTrashFile("New.txt", "New file");

    UIGit.FileStatus status = uiGit.getFileStatus("Test.txt");

    assertEquals(List.of("Test.txt"), sortedNames(status.unstaged()));
    assertTrue(status.staged().isEmpty());
  }

  @Test
  public void testFileStatusOfARepositoryThatCanNoLongerBeReadIsEmpty() throws Exception {
    // JGit reports an unreadable repository with an unchecked exception. The status is read on
    // every click in an editor, so it must not reach the UI.
    Git unreadable = mock(Git.class);
    StatusCommand statusCommand = mock(StatusCommand.class);
    doReturn(statusCommand).when(unreadable).status();
    doThrow(new JGitInternalException("Unable to read the index")).when(statusCommand).call();
    uiGit.setGit(unreadable);

    UIGit.FileStatus status = uiGit.getFileStatus(null);

    assertTrue(status.staged().isEmpty());
    assertTrue(status.unstaged().isEmpty());
    assertTrue(status.ignored().isEmpty());
  }

  @Test
  public void testStateStampChangesWithTheIndexAndHead() throws Exception {
    initialCommit();
    String committed = uiGit.getStateStamp();

    writeTrashFile("New.txt", "New file");
    assertEquals(committed, uiGit.getStateStamp());

    git.add().addFilepattern("New.txt").call();
    String added = uiGit.getStateStamp();
    assertNotEquals(committed, added);

    git.commit().setMessage("second commit").call();
    assertNotEquals(added, uiGit.getStateStamp());
  }

  @Test
  public void testIsIgnoredLooksAtTheFoldersAbove() throws Exception {
    initialCommit();

    // A project in the build output of the repository, the way the samples project of a Hop
    // client built from source sits in the Hop repository
    writeTrashFile(".gitignore", "target/\n");
    writeTrashFile("assemblies/client/target/hop/config/projects/samples/a.hpl", "<pipeline/>");
    writeTrashFile("src/b.hpl", "<pipeline/>");

    assertTrue(uiGit.isIgnored("assemblies/client/target/hop/config/projects/samples"));
    assertTrue(uiGit.isIgnored("assemblies/client/target"));
    assertFalse(uiGit.isIgnored("assemblies/client"));
    assertFalse(uiGit.isIgnored("src"));
    assertFalse(uiGit.isIgnored(""));
  }

  @Test
  public void testIsIgnoredWithoutRegardToCase() throws Exception {
    initialCommit();

    writeTrashFile(".gitignore", "target/\n");
    writeTrashFile("Target/projects/samples/a.hpl", "<pipeline/>");

    assertFalse(uiGit.isIgnored("Target/projects/samples"));

    db.getConfig()
        .setBoolean(
            ConfigConstants.CONFIG_CORE_SECTION,
            null,
            CaseInsensitiveIgnores.CONFIG_KEY_IGNORECASE,
            true);
    db.getConfig().save();

    assertTrue(uiGit.isIgnored("Target/projects/samples"));
  }

  @Test
  public void testCreateBranchFromTag() throws Exception {
    RevCommit tagged = initialCommit();

    uiGit.createTag("lightweight");
    Ref annotatedTag = git.tag().setName("annotated").setMessage("Annotated tag").call();

    // Move the current branch forward, a branch created from a tag has to start at the tagged
    // commit and not at HEAD
    writeTrashFile("Test2.txt", "Hello world");
    uiGit.add("Test2.txt");
    RevCommit head = git.commit().setMessage("second commit").call();
    assertNotEquals(tagged.getId(), head.getId());

    assertTrue(
        uiGit.createBranch("from-lightweight", uiGit.getExpandedName("lightweight", VCS.TYPE_TAG)));
    assertEquals("from-lightweight", uiGit.getBranch());
    assertEquals(tagged.getId(), db.resolve(Constants.HEAD));

    // An annotated tag points at a tag object, it has to be peeled to the commit
    uiGit.checkout(Constants.MASTER);
    assertTrue(uiGit.createBranch("from-annotated", annotatedTag.getName()));
    assertEquals("from-annotated", uiGit.getBranch());
    assertEquals(tagged.getId(), db.resolve(Constants.HEAD));
  }

  @Test
  public void testCloneShouldFail() throws Exception {
    // WhenDirAlreadyExists
    boolean success = uiGit.cloneRepo(db.getDirectory().getPath(), db.getDirectory().getPath());
    assertFalse(success);

    // WhenURLNotFound
    File file = createTempFile();
    success = uiGit.cloneRepo(file.getPath(), "fakeURL");
    assertFalse(success);
    assertFalse(file.exists());
  }

  @Test
  public void testMergeBranchWithUncommittedChangesExplainsWhatToDo() throws Exception {
    initialCommit();
    commitOnBranch("develop", "Test.txt", "Hello from develop");

    // Let master move on as well, so merging develop is a real merge and not a fast-forward
    //
    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Other.txt", "Hello master");
    git.add().addFilepattern("Other.txt").call();
    git.commit().setMessage("master commit").call();

    // Leave an uncommitted change in the file the merge needs to touch
    //
    writeTrashFile("Test.txt", "Uncommitted work");

    assertFalse(uiGit.mergeBranch("develop", MergeStrategy.RECURSIVE));
    assertMergeFailureExplained();
  }

  @Test
  public void testFastForwardMergeWithUncommittedChangesExplainsWhatToDo() throws Exception {
    initialCommit();
    commitOnBranch("develop", "Test.txt", "Hello from develop");

    // Master is untouched, so merging develop fast-forwards. The checkout of Test.txt can't happen
    // while it holds uncommitted changes.
    //
    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Uncommitted work");

    assertFalse(uiGit.mergeBranch("develop", MergeStrategy.RECURSIVE));
    assertMergeFailureExplained();
  }

  @Test
  public void testMergeBranchWithStagedButUncommittedWorkIsNotReportedAsSuccess() throws Exception {
    initialCommit();

    // Stage a file on the branch but never commit it, so the branch holds no commits of its own
    //
    git.branchCreate().setName("test-branch").call();
    git.checkout().setName("test-branch").call();
    writeTrashFile("bogus-pipeline.hpl", "not committed");
    git.add().addFilepattern("bogus-pipeline.hpl").call();

    git.checkout().setName(Constants.MASTER).call();

    // There is nothing to merge, so this is not a successful merge
    //
    assertFalse(uiGit.mergeBranch("test-branch", MergeStrategy.RECURSIVE));

    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
    verify(uiGit).showMessageBox(anyString(), message.capture());

    assertTrue(message.getValue(), message.getValue().contains("is already up to date with"));
    assertTrue(message.getValue(), message.getValue().contains("You have uncommitted changes"));
    assertTrue(message.getValue(), message.getValue().contains("bogus-pipeline.hpl"));
  }

  @Test
  public void testMergeBranchUpToDateWithCleanWorkingTreeDoesNotMentionUncommittedChanges()
      throws Exception {
    initialCommit();
    git.branchCreate().setName("test-branch").call();

    assertFalse(uiGit.mergeBranch("test-branch", MergeStrategy.RECURSIVE));

    // Nothing to act on: the status bar says so, no dialog to click away
    //
    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
    verify(uiGit).showStatusMessage(message.capture());
    verify(uiGit, never()).showMessageBox(anyString(), anyString());

    assertTrue(message.getValue(), message.getValue().contains("is already up to date with"));
    assertFalse(message.getValue().contains("You have uncommitted changes"));
  }

  /** The user needs to know which file is in the way and how to get past it. */
  private void assertMergeFailureExplained() {
    ArgumentCaptor<String> message = ArgumentCaptor.forClass(String.class);
    verify(uiGit).showError(anyString(), message.capture());

    assertTrue(message.getValue(), message.getValue().contains("Test.txt"));
    assertTrue(
        message.getValue(),
        message.getValue().contains("Please commit or revert your changes before you merge"));
  }

  /**
   * Every rule has to end up on a line of its own. Appending without a newline glued the rules
   * together into a single pattern which ignored neither file.
   */
  @Test
  public void testAddPathToIgnoreWritesEachRuleOnItsOwnLine() throws Exception {
    initialCommit();
    writeTrashFile("first.txt", "first");
    writeTrashFile("second.txt", "second");

    uiGit.addPathToIgnore("first.txt");
    uiGit.addPathToIgnore("second.txt");

    assertEquals(
        List.of("/first.txt", "/second.txt"), readLines(new File(db.getWorkTree(), ".gitignore")));

    // Both rules are understood by git, which is what the newline is there for
    //
    Set<String> ignored = uiGit.getIgnored(null);
    assertTrue(ignored.toString(), ignored.contains("first.txt"));
    assertTrue(ignored.toString(), ignored.contains("second.txt"));
  }

  /**
   * A .gitignore does not have to end with a newline. Appending to one that doesn't used to glue
   * the new rule onto the last one, breaking a rule which was already there.
   */
  @Test
  public void testAddPathToIgnoreKeepsARuleWrittenWithoutATrailingNewline() throws Exception {
    initialCommit();
    writeTrashFile(".gitignore", "existing.txt");
    writeTrashFile("existing.txt", "existing");
    writeTrashFile("added.txt", "added");

    uiGit.addPathToIgnore("added.txt");

    assertEquals(
        List.of("existing.txt", "/added.txt"), readLines(new File(db.getWorkTree(), ".gitignore")));

    Set<String> ignored = uiGit.getIgnored(null);
    assertTrue(ignored.toString(), ignored.contains("existing.txt"));
    assertTrue(ignored.toString(), ignored.contains("added.txt"));
  }

  /** The same path twice leaves one rule: the duplicate check reads whole lines. */
  @Test
  public void testAddPathToIgnoreDoesNotWriteTheSamePathTwice() throws Exception {
    initialCommit();
    writeTrashFile("once.txt", "once");

    uiGit.addPathToIgnore("once.txt");
    uiGit.addPathToIgnore("once.txt");

    assertEquals(List.of("/once.txt"), readLines(new File(db.getWorkTree(), ".gitignore")));
  }

  /**
   * A rule covers the one file it was added for. A bare name matches at every depth, so ignoring a
   * file in the root used to ignore every file of that name in the folders below.
   */
  @Test
  public void testAddPathToIgnoreLeavesAFileOfTheSameNameInAnotherFolderAlone() throws Exception {
    initialCommit();
    writeTrashFile("notes.txt", "root");
    writeTrashFile("sub/notes.txt", "nested");

    uiGit.addPathToIgnore("notes.txt");

    Set<String> ignored = uiGit.getIgnored(null);
    assertTrue(ignored.toString(), ignored.contains("notes.txt"));
    assertFalse(ignored.toString(), ignored.contains("sub/notes.txt"));
    assertTrue(git.status().call().getUntracked().contains("sub/notes.txt"));
  }

  /**
   * The characters of a glob, a comment and a negation are part of the name: the rule ignores that
   * file and does not turn into a pattern over its neighbours.
   */
  @Test
  public void testAddPathToIgnoreTakesSpecialCharactersLiterally() throws Exception {
    initialCommit();
    writeTrashFile("data[1].txt", "bracket");
    writeTrashFile("data1.txt", "neighbour");
    writeTrashFile("#draft.txt", "hash");
    writeTrashFile("!important.txt", "bang");

    uiGit.addPathToIgnore("data[1].txt");
    uiGit.addPathToIgnore("#draft.txt");
    uiGit.addPathToIgnore("!important.txt");

    Set<String> ignored = uiGit.getIgnored(null);
    assertTrue(ignored.toString(), ignored.contains("data[1].txt"));
    assertTrue(ignored.toString(), ignored.contains("#draft.txt"));
    assertTrue(ignored.toString(), ignored.contains("!important.txt"));
    assertFalse(ignored.toString(), ignored.contains("data1.txt"));
  }

  /** A .gitignore from before the rules were anchored already covers the file: nothing is added. */
  @Test
  public void testAddPathToIgnoreKeepsARuleWrittenWithoutTheAnchor() throws Exception {
    initialCommit();
    writeTrashFile(".gitignore", "legacy.txt\n");
    writeTrashFile("legacy.txt", "legacy");

    uiGit.addPathToIgnore("legacy.txt");

    assertEquals(List.of("legacy.txt"), readLines(new File(db.getWorkTree(), ".gitignore")));
  }

  /** A .gitignore written on Windows keeps its line endings instead of ending up mixed. */
  @Test
  public void testAddPathToIgnoreFollowsTheLineEndingsOfTheFile() throws Exception {
    initialCommit();
    writeTrashFile(".gitignore", "existing.txt\r\n");

    uiGit.addPathToIgnore("added.txt");

    String content =
        new String(
            java.nio.file.Files.readAllBytes(new File(db.getWorkTree(), ".gitignore").toPath()),
            StandardCharsets.UTF_8);
    assertEquals("existing.txt\r\n/added.txt\r\n", content);
  }

  /** The .gitignore is staged, so the new rule is part of the next commit. */
  @Test
  public void testAddPathToIgnoreStagesANewlyCreatedGitIgnore() throws Exception {
    initialCommit();
    writeTrashFile("generated.txt", "generated");

    uiGit.addPathToIgnore("generated.txt");

    assertTrue(git.status().call().getAdded().contains(".gitignore"));
  }

  /** A .gitignore which was already committed is staged too, not only a newly created one. */
  @Test
  public void testAddPathToIgnoreStagesAnExistingGitIgnore() throws Exception {
    writeTrashFile(".gitignore", "existing.txt\n");
    git.add().addFilepattern(".gitignore").call();
    git.commit().setMessage("initial commit").call();
    writeTrashFile("generated.txt", "generated");

    uiGit.addPathToIgnore("generated.txt");

    assertTrue(git.status().call().getChanged().contains(".gitignore"));
    assertTrue(uiGit.getUnstagedFiles().stream().noneMatch(f -> f.getName().equals(".gitignore")));
  }

  private List<String> readLines(File file) throws Exception {
    return java.nio.file.Files.readAllLines(file.toPath(), StandardCharsets.UTF_8).stream()
        .filter(line -> !line.isBlank())
        .toList();
  }

  /**
   * A merge has to be recorded as a merge. Committing the resolved conflict used to reset the whole
   * index first, which cleared MERGE_HEAD and left an ordinary commit behind: git no longer
   * considered the branch merged and replayed everything on the next merge.
   */
  @Test
  public void testCommitPathsAfterAMergeRecordsBothParents() throws Exception {
    RevCommit base = initialCommit();
    commitOnBranch("develop", "Test.txt", "Hello from develop");
    RevCommit develop = git.getRepository().parseCommit(git.getRepository().resolve("develop"));

    // Let master change the same file, so merging develop conflicts
    //
    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Hello from master");
    git.add().addFilepattern("Test.txt").call();
    RevCommit master = git.commit().setMessage("master commit").call();

    // A merge which stops on conflicts is not reported as merged
    //
    assertFalse(uiGit.mergeBranch("develop", MergeStrategy.RECURSIVE));
    assertEquals(RepositoryState.MERGING, uiGit.getRepositoryState());

    // Resolve the conflict the way the commit perspective does: accept a side, then commit
    //
    uiGit.add("Test.txt.ours");
    assertEquals(RepositoryState.MERGING_RESOLVED, uiGit.getRepositoryState());

    assertTrue(
        uiGit.commitPaths(List.of("Test.txt"), "John Doe <john@example.com>", "Merged", false));

    RevCommit merged = git.getRepository().parseCommit(git.getRepository().resolve(Constants.HEAD));
    assertEquals("The merge has to be recorded as a merge commit", 2, merged.getParentCount());
    assertEquals(master, merged.getParent(0));
    assertEquals(develop, merged.getParent(1));
    assertEquals(RepositoryState.SAFE, uiGit.getRepositoryState());
    assertNotEquals(base, merged);
  }

  /**
   * The commit records the paths which were asked for and nothing else, whether or not the caller
   * knew about everything that was staged.
   */
  @Test
  public void testCommitPathsCommitsOnlyTheGivenPaths() throws Exception {
    initialCommit();

    writeTrashFile("Committed.txt", "in the commit");
    writeTrashFile("Unchecked.txt", "left out of the commit");
    git.add().addFilepattern("Committed.txt").call();
    git.add().addFilepattern("Unchecked.txt").call();

    // Staged after the caller read its file list, so it is not in the selection either
    //
    writeTrashFile("StagedInTheMeantime.txt", "staged behind the GUI's back");
    git.add().addFilepattern("StagedInTheMeantime.txt").call();

    assertTrue(
        uiGit.commitPaths(
            List.of("Committed.txt"), "John Doe <john@example.com>", "One file only", false));

    String head = uiGit.getCommitId(Constants.HEAD);
    List<UIFile> committed = uiGit.getStagedFiles(uiGit.getParentCommitId(head), head);
    assertEquals(1, committed.size());
    assertEquals("Committed.txt", committed.get(0).getName());

    // Both of the others are out of the index and still on disk, nothing was thrown away
    //
    Status status = git.status().call();
    assertTrue(status.getUntracked().contains("Unchecked.txt"));
    assertTrue(status.getUntracked().contains("StagedInTheMeantime.txt"));
    assertTrue(new File(db.getWorkTree(), "Unchecked.txt").exists());
    assertTrue(new File(db.getWorkTree(), "StagedInTheMeantime.txt").exists());
  }

  /**
   * Committing part of a merge is not possible, so the whole index goes in and the resolution the
   * user staged is never quietly dropped.
   */
  @Test
  public void testCommitPathsDuringAMergeKeepsTheRestOfTheIndexStaged() throws Exception {
    initialCommit();
    commitOnBranch("develop", "Test.txt", "Hello from develop");

    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Hello from master");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("master commit").call();

    assertFalse(uiGit.mergeBranch("develop", MergeStrategy.RECURSIVE));
    uiGit.add("Test.txt.ours");

    // Another file staged during the merge has to survive into the merge commit
    //
    writeTrashFile("AlsoResolved.txt", "resolved as well");
    git.add().addFilepattern("AlsoResolved.txt").call();

    assertTrue(
        uiGit.commitPaths(List.of("Test.txt"), "John Doe <john@example.com>", "Merged", false));

    String head = uiGit.getCommitId(Constants.HEAD);
    List<UIFile> committed = uiGit.getStagedFiles(uiGit.getParentCommitId(head), head);
    assertTrue(committed.stream().anyMatch(file -> file.getName().equals("AlsoResolved.txt")));
    assertTrue(uiGit.isClean());
  }

  /**
   * A commit that fails must leave the files it was asked to commit staged, so nothing has to be
   * staged a second time to retry.
   */
  @Test
  public void testCommitPathsLeavesTheSelectionStagedWhenTheCommitFails() throws Exception {
    initialCommit();

    writeTrashFile("Staged.txt", "staged content");

    // A malformed author name (no e-mail address) makes the commit itself fail
    //
    assertThrows(
        Exception.class,
        () -> uiGit.commitPaths(List.of("Staged.txt"), "no email address", "Nope", false));

    assertTrue(git.status().call().getAdded().contains("Staged.txt"));
  }

  /** Revert takes the version of the parent: what the file looked like before that commit. */
  @Test
  public void testRestorePathFromCommitPutsBackTheContentOfThatCommit() throws Exception {
    writeTrashFile("Test.txt", "first");
    git.add().addFilepattern("Test.txt").call();
    RevCommit first = git.commit().setMessage("first").call();

    writeTrashFile("Test.txt", "second");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("second").call();

    uiGit.restorePathFromCommit("Test.txt", first.getId().name());

    assertEquals("first", read(new File(db.getWorkTree(), "Test.txt")));
    assertTrue(git.status().call().getChanged().contains("Test.txt"));
  }

  @Test
  public void testRestorePathFromCommitPreservesUnstagedChanges() throws Exception {
    RevCommit first = initialCommit();

    writeTrashFile("Test.txt", "second");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("second").call();

    writeTrashFile("Test.txt", "MY LOCAL WORK");
    String headBefore = git.getRepository().resolve(Constants.HEAD).name();

    HopException error =
        assertThrows(
            HopException.class,
            () -> uiGit.restorePathFromCommit("Test.txt", first.getId().name()));

    assertTrue(error.getMessage().contains("uncommitted changes"));
    assertEquals("MY LOCAL WORK", read(new File(db.getWorkTree(), "Test.txt")));
    assertEquals(headBefore, git.getRepository().resolve(Constants.HEAD).name());
    assertTrue(git.status().call().getModified().contains("Test.txt"));
  }

  @Test
  public void testRestorePathFromCommitPreservesStagedChanges() throws Exception {
    RevCommit first = initialCommit();

    writeTrashFile("Test.txt", "second");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("second").call();

    writeTrashFile("Test.txt", "MY STAGED WORK");
    git.add().addFilepattern("Test.txt").call();
    String headBefore = git.getRepository().resolve(Constants.HEAD).name();

    HopException error =
        assertThrows(
            HopException.class,
            () -> uiGit.restorePathFromCommit("Test.txt", first.getId().name()));

    assertTrue(error.getMessage().contains("uncommitted changes"));
    assertEquals("MY STAGED WORK", read(new File(db.getWorkTree(), "Test.txt")));
    assertEquals(headBefore, git.getRepository().resolve(Constants.HEAD).name());
    assertTrue(git.status().call().getChanged().contains("Test.txt"));
  }

  @Test
  public void testRestorePathFromCommitAllowsChangesToOtherPaths() throws Exception {
    RevCommit first = initialCommit();

    writeTrashFile("Test.txt", "second");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("second").call();

    writeTrashFile("Other.txt", "MY LOCAL WORK");
    uiGit.restorePathFromCommit("Test.txt", first.getId().name());

    assertEquals("Hello world", read(new File(db.getWorkTree(), "Test.txt")));
    assertEquals("MY LOCAL WORK", read(new File(db.getWorkTree(), "Other.txt")));
    assertTrue(git.status().call().getUntracked().contains("Other.txt"));
  }

  @Test
  public void testRestorePathFromCommitPreservesChangesWhenRemovingAddedPath() throws Exception {
    RevCommit first = initialCommit();

    writeTrashFile("Added.txt", "added later");
    git.add().addFilepattern("Added.txt").call();
    git.commit().setMessage("add a file").call();

    writeTrashFile("Added.txt", "MY LOCAL WORK");
    String headBefore = git.getRepository().resolve(Constants.HEAD).name();
    HopException error =
        assertThrows(
            HopException.class,
            () -> uiGit.restorePathFromCommit("Added.txt", first.getId().name()));

    assertTrue(error.getMessage().contains("uncommitted changes"));
    assertEquals("MY LOCAL WORK", read(new File(db.getWorkTree(), "Added.txt")));
    assertEquals(headBefore, git.getRepository().resolve(Constants.HEAD).name());
    assertTrue(git.status().call().getModified().contains("Added.txt"));
  }

  @Test
  public void testRestorePathFromCommitPreservesUntrackedFileWhenRestoringDeletedPath()
      throws Exception {
    RevCommit first = initialCommit();

    git.rm().addFilepattern("Test.txt").call();
    git.commit().setMessage("delete the file").call();
    writeTrashFile("Test.txt", "MY LOCAL WORK");
    String headBefore = git.getRepository().resolve(Constants.HEAD).name();

    HopException error =
        assertThrows(
            HopException.class,
            () -> uiGit.restorePathFromCommit("Test.txt", first.getId().name()));

    assertTrue(error.getMessage().contains("uncommitted changes"));
    assertEquals("MY LOCAL WORK", read(new File(db.getWorkTree(), "Test.txt")));
    assertEquals(headBefore, git.getRepository().resolve(Constants.HEAD).name());
    assertTrue(git.status().call().getUntracked().contains("Test.txt"));
  }

  /**
   * Reverting a file which the commit added means removing it: its parent does not have the file,
   * so restoring that state deletes it here.
   */
  @Test
  public void testRestorePathFromCommitRemovesAPathTheCommitDoesNotHave() throws Exception {
    RevCommit first = initialCommit();

    writeTrashFile("Added.txt", "added later");
    git.add().addFilepattern("Added.txt").call();
    git.commit().setMessage("add a file").call();

    uiGit.restorePathFromCommit("Added.txt", first.getId().name());

    assertFalse(new File(db.getWorkTree(), "Added.txt").exists());
    assertTrue(git.status().call().getRemoved().contains("Added.txt"));
  }

  /** Reverting a file which the commit deleted brings it back. */
  @Test
  public void testRestorePathFromCommitBringsBackADeletedPath() throws Exception {
    RevCommit first = initialCommit();

    git.rm().addFilepattern("Test.txt").call();
    git.commit().setMessage("delete the file").call();
    assertFalse(new File(db.getWorkTree(), "Test.txt").exists());

    uiGit.restorePathFromCommit("Test.txt", first.getId().name());

    assertEquals("Hello world", read(new File(db.getWorkTree(), "Test.txt")));
  }

  /**
   * The commit records the one path it was given. Anything else which happened to be staged used to
   * be swept into it under a message about a single file.
   */
  @Test
  public void testCommitPathCommitsOnlyThatPath() throws Exception {
    initialCommit();

    writeTrashFile("Test.txt", "changed");
    writeTrashFile("Unrelated.txt", "staged by someone else");
    git.add().addFilepattern("Test.txt").call();
    git.add().addFilepattern("Unrelated.txt").call();

    assertTrue(uiGit.commitPath("Test.txt", "John Doe <john@example.com>", "One file only"));

    String head = uiGit.getCommitId(Constants.HEAD);
    List<UIFile> committed = uiGit.getStagedFiles(uiGit.getParentCommitId(head), head);
    assertEquals(1, committed.size());
    assertEquals("Test.txt", committed.get(0).getName());

    // The unrelated file is still staged, waiting for a commit of its own
    //
    assertTrue(git.status().call().getAdded().contains("Unrelated.txt"));
  }

  /** A path which already holds the content asked for has nothing to commit. */
  @Test
  public void testCommitPathReportsWhenThereIsNothingToCommit() throws Exception {
    RevCommit first = initialCommit();

    // Restoring the file to the version it already has changes nothing
    //
    uiGit.restorePathFromCommit("Test.txt", first.getId().name());

    assertFalse(uiGit.commitPath("Test.txt", "John Doe <john@example.com>", "Nothing to do"));
    assertEquals(first, git.getRepository().parseCommit(git.getRepository().resolve("HEAD")));
  }

  /** A branch whose commits are all in the current branch loses nothing when it is deleted. */
  @Test
  public void testIsBranchMergedWhenTheCurrentBranchHasItsCommits() throws Exception {
    initialCommit();
    commitOnBranch("feature", "Feature.txt", "feature work");
    git.checkout().setName(Constants.MASTER).call();
    git.merge().include(db.resolve("feature")).call();

    assertTrue(uiGit.isBranchMerged("feature"));
  }

  /** Commits that only a branch has are lost when it is deleted. */
  @Test
  public void testIsBranchMergedIsFalseForCommitsOnlyThatBranchHas() throws Exception {
    initialCommit();
    commitOnBranch("feature", "Feature.txt", "feature work");
    git.checkout().setName(Constants.MASTER).call();

    assertFalse(uiGit.isBranchMerged("feature"));
  }

  /**
   * Commits which were pushed to the remote branch the local one tracks are not lost either, the
   * way {@code git branch -d} sees it.
   */
  @Test
  public void testIsBranchMergedWhenTheTrackedRemoteBranchHasItsCommits() throws Exception {
    setupRemote();
    initialCommit();
    commitOnBranch("feature", "Feature.txt", "feature work");
    assertTrue(uiGit.push(VCS.TYPE_BRANCH, "feature"));
    git.fetch().call();
    StoredConfig config = db.getConfig();
    config.setString(
        ConfigConstants.CONFIG_BRANCH_SECTION,
        "feature",
        ConfigConstants.CONFIG_KEY_REMOTE,
        Constants.DEFAULT_REMOTE_NAME);
    config.setString(
        ConfigConstants.CONFIG_BRANCH_SECTION,
        "feature",
        ConfigConstants.CONFIG_KEY_MERGE,
        Constants.R_HEADS + "feature");
    config.save();
    git.checkout().setName(Constants.MASTER).call();

    assertTrue(uiGit.isBranchMerged("feature"));

    // A commit added locally after the push is not on the remote
    //
    git.checkout().setName("feature").call();
    writeTrashFile("Feature.txt", "more work");
    git.add().addFilepattern("Feature.txt").call();
    git.commit().setMessage("not pushed").call();
    git.checkout().setName(Constants.MASTER).call();

    assertFalse(uiGit.isBranchMerged("feature"));
  }

  @Test
  public void testIsBranchMergedOfAMissingBranchIsAnError() throws Exception {
    initialCommit();

    assertThrows(HopException.class, () -> uiGit.isBranchMerged("no-such-branch"));
  }

  /** The commit perspective and the explorer commit deleted files with the others. */
  @Test
  public void testCommitPathsCommitsADeletedFile() throws Exception {
    initialCommit();
    assertTrue(new File(db.getWorkTree(), "Test.txt").delete());

    assertTrue(
        uiGit.commitPaths(List.of("Test.txt"), "John Doe <john@example.com>", "Deleted", false));

    assertTrue(git.status().call().isClean());
    assertNull(TreeWalk.forPath(db, "Test.txt", headTree()));
  }

  @Test
  public void testStagedPathsExceptTheGivenOnes() throws Exception {
    initialCommit();
    writeTrashFile("A.txt", "a");
    writeTrashFile("sub/B.txt", "b");
    git.add().addFilepattern("A.txt").addFilepattern("sub/B.txt").call();

    assertEquals(List.of("sub/B.txt"), uiGit.getStagedPathsExcept(List.of("A.txt")));
    // Paths as the explorer gives them on Windows
    assertEquals(List.of("A.txt"), uiGit.getStagedPathsExcept(List.of("sub\\B.txt")));
  }

  private RevTree headTree() throws Exception {
    return git.getRepository().parseCommit(db.resolve(Constants.HEAD)).getTree();
  }

  private void commitOnBranch(String branch, String file, String content) throws Exception {
    git.branchCreate().setName(branch).call();
    git.checkout().setName(branch).call();
    writeTrashFile(file, content);
    git.add().addFilepattern(file).call();
    git.commit().setMessage(branch + " commit").call();
  }

  private RevCommit initialCommit() throws Exception {
    writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    return git.commit().setMessage("initial commit").call();
  }

  @Test
  public void testPushAsksAgainAfterRefusedCredentials() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      initialCommit();
      List<String[]> answers = answerPrompts(new String[] {"bad", "bad"}, null);

      // The first password is refused, the user cancels the second prompt
      assertFalse(uiGit.push());
      assertTrue(answers.isEmpty());

      // The next push asks again, and gets past the authentication with the right password
      answerPrompts(new String[] {"good", "pw"});
      HopException e = assertThrows(HopException.class, () -> uiGit.push());
      assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("not found"));
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testPushFailsAfterCredentialsForbidden() throws Exception {
    // A 403 may be an account without the rights for the push: asking again would not help
    try (AuthServer server = new AuthServer(403)) {
      server.addAsOrigin(git);
      initialCommit();
      List<String[]> answers = answerPrompts(new String[] {"bad", "bad"});

      HopException refused = assertThrows(HopException.class, () -> uiGit.push());
      assertTrue(refused.getMessage(), refused.getMessage().contains("rights"));
      assertTrue(answers.isEmpty());

      // The refused credentials are not sent again: the next push asks for others
      answerPrompts(new String[] {"good", "pw"});
      server.authorizations.clear();
      HopException e = assertThrows(HopException.class, () -> uiGit.push());
      assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("not found"));
      assertFalse(server.authorizations.contains(AuthServer.BAD));
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testFetchAsksAgainAfterCredentialsForbidden() throws Exception {
    try (AuthServer server = new AuthServer(403)) {
      server.addAsOrigin(git);
      uiGit.setCredential("bad", "bad");
      answerPrompts(new String[] {"good", "pw"});

      HopException refused = assertThrows(HopException.class, () -> uiGit.fetch());
      assertTrue(refused.getMessage(), refused.getMessage().contains("rights"));
      verify(uiGit, never()).promptUsernamePassword();

      // The good credentials get past the authentication, to a repository the server doesn't know
      assertThrows(HopException.class, () -> uiGit.fetch());
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testTheUserIsAskedThreeTimesAtMost() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      List<String[]> answers =
          answerPrompts(
              new String[] {"bad", "bad"},
              new String[] {"bad", "bad"},
              new String[] {"bad", "bad"});

      HopException e = assertThrows(HopException.class, () -> uiGit.fetch());
      assertTrue(e.getMessage(), e.getMessage().contains("3 times"));
      assertTrue(answers.isEmpty());
      verify(uiGit, times(3)).promptUsernamePassword();
    }
  }

  @Test
  public void testAutomaticFetchKeepsTheCredentials() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      uiGit.setCredential("bad", "bad");

      // From the timer thread: no prompt, and credentials the user may be replacing are kept
      assertThrows(HopException.class, () -> uiGit.fetch(false));
      verify(uiGit, never()).promptUsernamePassword();
      verify(uiGit, never()).showAuthenticationError(any());
      assertTrue(uiGit.hasCredentials());
    }
  }

  @Test
  public void testCloneAsksAgainAfterRefusedCredentials() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      uiGit.setCredential("bad", "bad");
      answerPrompts(new String[] {"good", "pw"});

      // The good credentials get past the authentication, to a repository the server doesn't know
      assertFalse(uiGit.cloneRepo(createTempFile().getPath(), server.url()));
      verify(uiGit).showAuthenticationError(any());
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testCloneWithATokenDoesNotAsk() throws Exception {
    try (AuthServer server = new AuthServer(403)) {
      uiGit.setCredential("good", "pw");
      CredentialsProvider token = new UsernamePasswordCredentialsProvider("bad", "bad");

      assertFalse(uiGit.cloneRepo(createTempFile().getPath(), server.url(), token, 0));
      verify(uiGit, never()).promptUsernamePassword();
      // The credentials of the user were not involved: they are kept
      assertTrue(uiGit.hasCredentials());
    }
  }

  @Test
  public void testSetRemoteUrlAddsTheRemoteThenChangesIt() throws Exception {
    assertFalse(uiGit.hasRemote());

    uiGit.setRemoteUrl(" https://example.com/first.git ");
    assertTrue(uiGit.hasRemote());
    assertEquals("https://example.com/first.git", uiGit.getRemote());

    uiGit.setRemoteUrl("git@example.com:second.git");
    assertEquals("git@example.com:second.git", uiGit.getRemote());
    // Changing the URL keeps the fetch refspec of the remote
    assertEquals(
        1,
        new RemoteConfig(db.getConfig(), Constants.DEFAULT_REMOTE_NAME).getFetchRefSpecs().size());
  }

  @Test
  public void testSetRemoteUrlRefusesAnEmptyUrl() {
    assertThrows(HopException.class, () -> uiGit.setRemoteUrl("  "));
    assertFalse(uiGit.hasRemote());
  }

  @Test
  public void testRemoteGitConnectionIsKeptInTheRepositoryConfiguration() throws Exception {
    uiGit.setRemoteUrl("https://example.com/repo.git");
    assertNull(uiGit.getRemoteGitConnection());

    uiGit.setRemoteGitConnection(" my-gitea ");
    assertEquals("my-gitea", uiGit.getRemoteGitConnection());
    // Saved in .git/config, next to the remote
    db.getConfig().load();
    assertEquals(
        "my-gitea",
        db.getConfig()
            .getString(
                ConfigConstants.CONFIG_REMOTE_SECTION,
                Constants.DEFAULT_REMOTE_NAME,
                UIGit.CONFIG_KEY_GIT_CONNECTION));

    // Changing the URL keeps the association
    uiGit.setRemoteUrl("https://example.com/other.git");
    assertEquals("my-gitea", uiGit.getRemoteGitConnection());

    uiGit.setRemoteGitConnection(null);
    assertNull(uiGit.getRemoteGitConnection());
  }

  @Test
  public void testTheGitConnectionOfTheRemoteIsUsed() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      associateGitConnection("good", "pw");

      // The good credentials get past the authentication, to a repository the server doesn't know
      assertThrows(HopException.class, () -> uiGit.fetch());
      verify(uiGit, never()).promptUsernamePassword();
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testARefusedGitConnectionIsAnError() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      associateGitConnection("bad", "bad");
      // The user doesn't replace the Git connection

      HopException e = assertThrows(HopException.class, () -> uiGit.fetch());
      assertTrue(e.getMessage(), e.getMessage().contains("Git connection 'my-gitea'"));
      verify(uiGit, never()).promptUsernamePassword();
      assertFalse(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testAMissingGitConnectionIsAnError() throws Exception {
    try (AuthServer server = new AuthServer(401)) {
      server.addAsOrigin(git);
      uiGit.setRemoteGitConnection("deleted");

      HopException e = assertThrows(HopException.class, () -> uiGit.fetch());
      assertTrue(e.getMessage(), e.getMessage().contains("doesn't exist"));
      assertTrue(server.authorizations.isEmpty());
    }
  }

  /** Associates a Git connection using basic authentication with the remote. */
  private void associateGitConnection(String username, String password) throws Exception {
    GitConnection connection = GitCredentialsTest.basicConnection("my-gitea", username, password);
    gitConnections.put(connection.getName(), connection);
    uiGit.setRemoteGitConnection(connection.getName());
  }

  /**
   * Answers the credentials prompts in order, null for a cancelled prompt.
   *
   * @return the answers not given yet
   */
  private List<String[]> answerPrompts(String[]... answers) {
    List<String[]> remaining = new ArrayList<>(Arrays.asList(answers));
    doAnswer(
            invocation -> {
              String[] answer = remaining.remove(0);
              if (answer == null) {
                return false;
              }
              uiGit.setCredential(answer[0], answer[1]);
              return true;
            })
        .when(uiGit)
        .promptUsernamePassword();
    return remaining;
  }

  @Test
  public void testPushAsksAgainAfterCredentialsRefusedWithoutChallenge() throws Exception {
    // Gitea answers a 401 without an authentication challenge to the credentials it refuses
    try (AuthServer server = new AuthServer(401, false)) {
      server.addAsOrigin(git);
      initialCommit();
      List<String[]> answers = answerPrompts(new String[] {"bad", "bad"}, null);

      assertFalse(uiGit.push());
      assertTrue(answers.isEmpty());

      answerPrompts(new String[] {"good", "pw"});
      HopException e = assertThrows(HopException.class, () -> uiGit.push());
      assertTrue(e.getCause().getMessage(), e.getCause().getMessage().contains("not found"));
      assertTrue(server.authorizations.contains(AuthServer.GOOD));
    }
  }

  @Test
  public void testAuthenticationNotSupportedOnlyCountsWithCredentials() {
    TransportException e =
        new TransportException("https://example.com/repo.git: authentication not supported");

    // Without credentials the server is one JGit can't authenticate to: asking would not help
    assertFalse(uiGit.isAuthenticationFailure(e, null));

    assertTrue(
        uiGit.isAuthenticationFailure(e, new UsernamePasswordCredentialsProvider("bad", "bad")));
  }

  /**
   * A Git HTTP server that only accepts good:pw, and then knows no repository. It asks for basic
   * authentication, and answers the given status to other credentials.
   */
  private static class AuthServer implements AutoCloseable {
    static final String GOOD = basic("good", "pw");
    static final String BAD = basic("bad", "bad");

    final List<String> authorizations = Collections.synchronizedList(new ArrayList<>());
    private final HttpServer server;

    AuthServer(int refusedStatus) throws IOException {
      this(refusedStatus, refusedStatus == 401);
    }

    /**
     * @param challengeRefused whether the answer to refused credentials asks for basic
     *     authentication again
     */
    AuthServer(int refusedStatus, boolean challengeRefused) throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext(
          "/",
          exchange -> {
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            if (authorization != null) {
              authorizations.add(authorization);
            }
            if (GOOD.equals(authorization)) {
              exchange.sendResponseHeaders(404, -1);
            } else {
              if (authorization == null || challengeRefused) {
                exchange.getResponseHeaders().add("WWW-Authenticate", "Basic realm=\"git\"");
              }
              exchange.sendResponseHeaders(authorization == null ? 401 : refusedStatus, -1);
            }
            exchange.close();
          });
      server.start();
    }

    String url() {
      return "http://"
          + server.getAddress().getHostString()
          + ":"
          + server.getAddress().getPort()
          + "/repo.git";
    }

    void addAsOrigin(Git git) throws Exception {
      git.remoteAdd().setName(Constants.DEFAULT_REMOTE_NAME).setUri(new URIish(url())).call();
    }

    private static String basic(String username, String password) {
      return "Basic "
          + Base64.getEncoder()
              .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
