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

package org.apache.hop.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.IOUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.file.IHasFilename;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.replay.engine.ReplayWorkflowEngine;
import org.apache.hop.replay.engine.ReplayWorkflowRunConfiguration;
import org.apache.hop.replay.manifest.ActionSnapshotManifest;
import org.apache.hop.replay.workflow.WorkflowReplayGateAfterActionXp;
import org.apache.hop.replay.workflow.WorkflowReplayGateBeforeActionXp;
import org.apache.hop.workflow.WorkflowExecutionExtension;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engines.local.LocalWorkflowEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A replay gate that runs its action again when the file the action runs has changed. */
class ReplayGateFilesTest {

  @TempDir Path tempFolder;

  private Path pipelineFile;
  private WorkflowMeta workflowMeta;
  private ActionMeta actionMeta;

  /** A Pipeline action: runs a pipeline file, resolving its name as the real one does. */
  public static class RunsPipeline extends ActionDummy {
    private final String filename;

    public RunsPipeline(String name, String filename) {
      super(name);
      this.filename = filename;
    }

    @Override
    public String getPluginId() {
      return "PIPELINE";
    }

    @Override
    public String[] getReferencedObjectDescriptions() {
      return new String[] {"The pipeline"};
    }

    @Override
    public boolean[] isReferencedObjectEnabled() {
      return new boolean[] {true};
    }

    @Override
    public IHasFilename loadReferencedObject(
        int index, IHopMetadataProvider metadataProvider, IVariables variables) {
      PipelineMeta pipelineMeta = new PipelineMeta();
      pipelineMeta.setFilename(variables.resolve(filename));
      return pipelineMeta;
    }
  }

  /** A Workflow action: runs a workflow file whose own actions are given. */
  public static class RunsWorkflow extends ActionDummy {
    private final String filename;
    private final List<ActionMeta> actions;

    public RunsWorkflow(String name, String filename, List<ActionMeta> actions) {
      super(name);
      this.filename = filename;
      this.actions = actions;
    }

    @Override
    public String getPluginId() {
      return "WORKFLOW";
    }

    @Override
    public String[] getReferencedObjectDescriptions() {
      return new String[] {"The workflow"};
    }

    @Override
    public boolean[] isReferencedObjectEnabled() {
      return new boolean[] {true};
    }

    @Override
    public IHasFilename loadReferencedObject(
        int index, IHopMetadataProvider metadataProvider, IVariables variables) {
      WorkflowMeta workflow = new WorkflowMeta();
      workflow.setFilename(filename);
      actions.forEach(workflow::addAction);
      return workflow;
    }
  }

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    pipelineFile = tempFolder.resolve("load.hpl");
    Files.writeString(pipelineFile, "<pipeline>first version</pipeline>");
    workflowMeta = new WorkflowMeta();
    workflowMeta.setName("Files");
    actionMeta = new ActionMeta(new RunsPipeline("Load", pipelineFile.toString()));
    workflowMeta.addAction(actionMeta);
  }

  private void gate(boolean rerunWhenFilesChanged) {
    ReplayGate gate = new ReplayGate();
    gate.setSpoolDirectory(tempFolder.resolve("spool").toUri().toString());
    gate.setRerunWhenFilesChanged(rerunWhenFilesChanged);
    ReplayGateUtil.storeReplayGate(actionMeta, gate);
  }

  private LocalWorkflowEngine seal() throws Exception {
    LocalWorkflowEngine local = new LocalWorkflowEngine(workflowMeta);
    new WorkflowReplayGateBeforeActionXp()
        .callExtensionPoint(
            LogChannel.GENERAL,
            local,
            new WorkflowExecutionExtension(local, null, actionMeta, true));
    Result result = new Result();
    result.setResult(true);
    WorkflowExecutionExtension after =
        new WorkflowExecutionExtension(local, null, actionMeta, true);
    after.actionExecutionResult = result;
    new WorkflowReplayGateAfterActionXp().callExtensionPoint(LogChannel.GENERAL, local, after);
    return local;
  }

  private ActionSnapshotManifest manifest(LocalWorkflowEngine local) throws Exception {
    String spool =
        ReplayGateUtil.getActionSpoolPath(
            local,
            ReplayGateUtil.getReplayGate(actionMeta),
            "Files",
            local.getLogChannelId(),
            "Load");
    FileObject file = HopVfs.getFileObject(spool + "/action_manifest.json", local);
    return ActionSnapshotManifest.fromJson(
        IOUtils.toString(HopVfs.getInputStream(file), StandardCharsets.UTF_8));
  }

  /** Whether a replay of the sealed execution runs the action again. */
  private boolean replayRunsTheAction(LocalWorkflowEngine local) throws Exception {
    ReplayWorkflowEngine replay = new ReplayWorkflowEngine(workflowMeta);
    ReplayWorkflowRunConfiguration config = new ReplayWorkflowRunConfiguration();
    config.setSourceExecutionId(local.getLogChannelId());
    replay.setWorkflowRunConfiguration(
        new WorkflowRunConfiguration("replay", "", "", config, false));
    replay.setReplaying(true);
    WorkflowExecutionExtension before =
        new WorkflowExecutionExtension(replay, null, actionMeta, true);
    new WorkflowReplayGateBeforeActionXp().callExtensionPoint(LogChannel.GENERAL, replay, before);
    return before.executeAction;
  }

  @Test
  void anUnchangedFileIsRestoredAChangedFileRunsAgain() throws Exception {
    gate(true);
    LocalWorkflowEngine local = seal();
    Map<String, String> sealed = manifest(local).getFileHashes();
    assertEquals(1, sealed.size(), sealed.toString());
    assertTrue(sealed.containsKey(pipelineFile.toString()), sealed.toString());

    assertFalse(replayRunsTheAction(local));

    // Any save counts, also one that only changes the layout
    Files.writeString(pipelineFile, "<pipeline>first version</pipeline>\n");
    assertTrue(replayRunsTheAction(local));
  }

  @Test
  void aGateWithoutTheOptionRestoresTheResultAsBefore() throws Exception {
    gate(false);
    LocalWorkflowEngine local = seal();
    assertNull(manifest(local).getFileHashes());

    Files.writeString(pipelineFile, "<pipeline>second version</pipeline>");
    assertFalse(replayRunsTheAction(local));
  }

  @Test
  void aManifestSealedWithoutHashesIsComparedAsBefore() throws Exception {
    // Sealed by a gate without the option, or by an older Hop version
    gate(false);
    LocalWorkflowEngine local = seal();
    gate(true);

    Files.writeString(pipelineFile, "<pipeline>second version</pipeline>");
    assertFalse(replayRunsTheAction(local));
  }

  @Test
  void aNewGateHasTheOptionAndAGateSavedBeforeItDoesNot() {
    assertTrue(new ReplayGate().isRerunWhenFilesChanged());

    ActionMeta saved = new ActionMeta(new ActionDummy("Saved"));
    saved.setAttribute(ReplayDefaults.REPLAY_GATE_GROUP, ReplayDefaults.GATE_ATTR_ENABLED, "true");
    assertFalse(ReplayGateUtil.getReplayGate(saved).isRerunWhenFilesChanged());

    ReplayGate gate = new ReplayGate();
    ReplayGateUtil.storeReplayGate(saved, gate);
    assertTrue(ReplayGateUtil.getReplayGate(saved).isRerunWhenFilesChanged());
  }

  @Test
  void aPipelineThatASubWorkflowRunsIsFoundInTheFolderOfThatWorkflow() throws Exception {
    Path sub = Files.createDirectories(tempFolder.resolve("sub"));
    Path child = Files.writeString(sub.resolve("child.hwf"), "<workflow/>");
    Files.writeString(sub.resolve("load.hpl"), "<pipeline>in sub</pipeline>");
    Files.writeString(
        tempFolder.resolve("load.hpl"), "<pipeline>next to the main workflow</pipeline>");
    ActionMeta childAction =
        new ActionMeta(new RunsPipeline("Load", "${Internal.Entry.Current.Folder}/load.hpl"));
    ActionMeta main =
        new ActionMeta(new RunsWorkflow("Child", child.toString(), List.of(childAction)));
    IVariables variables = new org.apache.hop.core.variables.Variables();
    variables.setVariable("Internal.Entry.Current.Folder", tempFolder.toString());

    Map<String, String> hashes = ReplayGateFiles.hashes(main, null, variables, LogChannel.GENERAL);

    assertEquals(2, hashes.size(), hashes.toString());
    assertTrue(
        hashes.keySet().stream().anyMatch(f -> f.replace('\\', '/').endsWith("sub/load.hpl")),
        hashes.toString());
    // Looking at the files doesn't change the variables of the running workflow
    assertEquals(tempFolder.toString(), variables.getVariable("Internal.Entry.Current.Folder"));
  }

  @Test
  void onlyPipelineAndWorkflowActionsAreFollowed() throws Exception {
    ActionMeta script = new ActionMeta(new ActionDummy("Script"));

    assertTrue(
        ReplayGateFiles.hashes(script, null, new org.apache.hop.core.variables.Variables(), null)
            .isEmpty());
  }

  @Test
  void aChangedGoneOrNewFileIsAChange() {
    assertEquals(
        List.of("a.hpl", "b.hpl", "c.hpl"),
        ReplayGateFiles.changedFiles(
            Map.of("a.hpl", "1", "b.hpl", "2"), Map.of("a.hpl", "9", "c.hpl", "3")));
    assertTrue(ReplayGateFiles.changedFiles(Map.of("a.hpl", "1"), Map.of("a.hpl", "1")).isEmpty());
  }
}
