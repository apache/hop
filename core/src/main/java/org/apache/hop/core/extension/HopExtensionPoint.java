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

package org.apache.hop.core.extension;

import lombok.Getter;

@SuppressWarnings("java:S115")
public enum HopExtensionPoint {
  HopGuiInit("HopGui before the shell is created"),
  HopGuiStart("HopGui has started"),
  HopGuiEnd("HopGui is about to shut down"),
  OpenRecent("A recent file is opened"),

  PipelinePrepareExecution("A Pipeline begins to prepare execution"),
  PipelineStartThreads("A Pipeline begins to start"),
  PipelineStart("A Pipeline has started"),
  PipelineHeartbeat(
      "A signal sent at regular intervals to indicate that the Pipeline is still active"),
  PipelineFinish("A Pipeline finishes"),
  PipelineCompleted("A pipeline has completed after all finished listeners were fired"),
  PipelineExecutionFinished(
      "Observational: a local pipeline finished, after completion callbacks and error classification (Pipeline)"),
  PipelineFailed("A pipeline has failed, after its finished listeners (ExecutionFailure)"),
  PipelineMetaLoaded("Pipeline metadata was loaded"),

  PipelinePainterStart("Draw Pipeline or plugin metadata at the start (below the rest)"),
  PipelinePainterTransform("Draw additional information on top of a Pipeline transform icon"),
  PipelinePainterArrow("Draw additional information on top of a Pipeline hop (arrow)"),
  PipelinePainterEnd("Draw Pipeline or plugin metadata at the end (on top of all the rest)"),

  PipelineGraphMouseDown("A mouse down event occurred on the canvas"),
  PipelineGraphMouseUp("A mouse up event occurred on the canvas"),
  PipelineAfterOpen("A Pipeline file was opened (PipelineMeta)"),
  PipelineBeforeSave("A Pipeline file is about to be saved (PipelineMeta)"),
  PipelineAfterSave("A Pipeline file was saved (PipelineMeta)"),
  PipelineAfterSaveAs("A Pipeline file was saved with a new name (PipelineRenamedExtension)"),
  PipelineBeforeClose("A Pipeline file is about to be closed"),
  PipelineAfterClose("A Pipeline file was closed"),
  PipelineChanged("A Pipeline has been changed"),
  PipelineTransformRightClick("A right button was clicked on a transform"),
  PipelineGraphMouseMoved("The mouse was moved on the canvas"),
  PipelineGraphMouseDoubleClick("A left or right button was double-clicked in a Pipeline"),
  PipelineBeforeDeleteTransforms("Pipeline transforms about to be deleted"),
  PipelineTransformRenamed(
      "A pipeline transform was renamed (TransformNameChange: pipeline, old name, new name)"),

  HopGuiPipelineMetaExecutionStart("Hop GUI initiates the execution of a pipeline (PipelineMeta)"),
  HopGuiPipelineExecutionConfiguration(
      "Right before Hop UI configuration of Pipeline to be executed takes place"),
  HopGuiPipelineBeforeStart("Right before the Pipeline is started (Pipeline)"),

  HopGuiWorkflowBeforeStart("Right before the workflow is started"),
  RunConfigurationSelection("Check when run configuration is selected"),
  RunConfigurationIsRemote("Check when run configuration is pointing to a remote server"),
  HopGuiRunConfiguration("Send the run configuration"),

  WorkflowStart("A workflow starts"),
  WorkflowFinish("A workflow finishes"),
  WorkflowBeforeActionExecution("Before a action executes"),
  WorkflowAfterActionExecution("After a action executes"),
  ActionFailed("An action has failed: it threw an exception or reported errors (ExecutionFailure)"),
  WorkflowFailed("A workflow has failed: it ended with a false result (ExecutionFailure)"),
  WorkflowBeginProcessing("Start of a workflow at the end of the log table handling"),
  WorkflowActionExecutionStarting(
      "Observational: an actual executable action clone is about to run (WorkflowExecutionExtension)"),
  WorkflowActionExecutionFinished(
      "Observational: an actual executable action clone's lifecycle processing exited, normally or exceptionally (WorkflowExecutionExtension)"),
  WorkflowChildLaunch(
      "Observational: a child workflow worker was scheduled or its launch attempt ended (WorkflowChildLaunch)"),
  WorkflowExecutionFinished(
      "Observational: a workflow execution attempt has finished finalization, including listener failures (Workflow)"),

  WorkflowPainterStart("Draw workflow or plugin metadata at the start (below the rest)"),
  WorkflowPainterAction("Draw additional information on top of a action copy icon"),
  WorkflowPainterArrow("Draw additional information on top of a workflow hop (arrow)"),
  WorkflowPainterEnd("Draw workflow or plugin metadata at the end (on top of all the rest)"),

  WorkflowGraphMouseDown("A left or right button was clicked in a workflow"),
  WorkflowGraphMouseUp("A mouse up event occurred on the workflow canvas"),
  WorkflowBeforeOpen("A workflow file is about to be opened"),
  WorkflowAfterOpen("A workflow file was opened"),
  WorkflowBeforeSave("A workflow file is about to be saved"),
  WorkflowAfterSave("A workflow file was saved"),
  WorkflowBeforeClose("A workflow file is about to be closed"),
  WorkflowAfterClose("A workflow file was closed"),
  WorkflowChanged("A workflow has been changed"),
  WorkflowGraphMouseDoubleClick("A left or right button was double-clicked in a workflow"),
  WorkflowDialogShowRetrieveLogTableFields(
      "Show or retrieve the contents of the fields of a log channel on the log channel composite"),

  WorkflowMetaLoaded("Workflow metadata was loaded"),
  HopGuiWorkflowMetaExecutionStart("Hop UI initiates the execution of a workflow (WorkflowMeta)"),
  HopGuiWorkflowExecutionConfiguration(
      "Right before Hop UI configuration of workflow to be executed takes place"),

  DatabaseCreated("A database connection was created"),
  DatabaseConnected("A connection to a database was made"),
  DatabaseDisconnected("A connection to a database was terminated"),

  TransformBeforeInitialize("Right before a transform is about to be initialized"),
  TransformAfterInitialize("After a transform is initialized"),

  TransformBeforeStart("Right before a transform is about to be started"),
  TransformFinished("After a transform has finished"),
  TransformDisposed(
      "Observational: a local transform copy was disposed and disposal errors were classified (TransformMetaDataCombi)"),
  TransformFailed("A transform has failed to initialize or to process rows (ExecutionFailure)"),

  BeforeCheckTransforms("Right before a set of transforms is about to be verified."),
  AfterCheckTransforms("After a set of transforms has been checked for warnings/errors."),
  BeforeCheckTransform("Right before a transform is about to be verified."),
  AfterCheckTransform("After a transform has been checked for warnings/errors."),
  AfterCheckActions("After a set of workflow actions has been checked for warnings/errors."),

  /**
   * The Problems tab force-refresh button has cleared the database cache. The payload is the active
   * editor ({@code HopGuiAbstractGraph}). Listeners re-lint every open editor, including that one.
   * The button also re-checks the active editor itself.
   */
  ProblemsForceRefresh(
      "Problems tab force refresh, after the database cache was cleared (active HopGuiAbstractGraph)"),

  HopServerInit("Right before the Hop server starts"),
  HopServerRequest("Observational: an incoming Hop Server HTTP request (ServerRequestObservation)"),
  HopServerStartup("Right after the Hop server has started and is fully functional"),
  HopServerShutdown("Right before the Hop server will shutdown"),
  HopServerTerminate("Right after the Hop server shutdown"),
  HopServerCalculateFilename(
      "Right after the server configuration filename is determined, before it is used"),

  HopGuiFileOpenDialog(
      "Allows you to modify the file dialog before it's shown. If you want to show your own, set doIt to false ("),
  HopGuiNewPipelineTab("Determine the tab name of a pipeline (HopGuiPipelineGraph)"),
  HopGuiNewWorkflowTab("Determine the tab name of a workflow (HopGuiJobGraph)"),

  HopGuiMetadataObjectCreateBeforeDialog(
      "A new metadata object is created. Before showing the dialog"),
  HopGuiMetadataObjectCreated("A new metadata object is created"),
  HopGuiMetadataObjectUpdated("A metadata object is updated"),
  HopGuiMetadataObjectDeleted("A metadata object is deleted"),

  HopGuiGetSearchablesLocations("Get a list of searchables locations (List<ISearchablesLocation>)"),

  /**
   * Called when the file explorer searches for references to a pipeline or workflow file, so
   * plugins can contribute their own results. Payload is {@code HopGuiFindReferencesExtension} (in
   * the ui module), carrying the file path, the variables used to resolve it, and the mutable list
   * of {@link org.apache.hop.core.search.ISearchResult}s.
   */
  HopGuiFindReferences(
      "Extend the references found for a pipeline or workflow file in the file explorer (HopGuiFindReferencesExtension)"),

  HopGuiPipelineGraphAreaHover(
      "Mouse is hovering over a drawn area in a pipeline graph (HopGuiTooltipExtension)"),
  HopGuiWorkflowGraphAreaHover(
      "Mouse is hovering over a drawn area in a workflow graph (HopGuiTooltipExtension)"),

  HopRunCalculateFilename("Right after the filename is determined, before it is used in any way"),
  HopRunProcessStarted(
      "Observational: standalone HopRun JVM after plugin discovery (HopLifecycle.Owner)"),
  HopRunStart("At the start of the HopRun command line, before loading metadata execution"),
  HopRunEnd("At the end of the HopRun command line execution"),

  HopGuiPipelineAfterClose("Called after a pipeline is closed in the Hop GUI (PipelineMeta)"),
  HopGuiWorkflowAfterClose("Called after a workflow is closed in the Hop GUI (WorkflowMeta)"),

  /**
   * Called before Hop GUI commits files to git, so that optional plugins can inspect what is about
   * to be committed and refuse it. Payload is a GUI extension object (see ui module) carrying the
   * git directory, the files being committed, and a cancel flag the listener sets to stop the
   * commit.
   *
   * <p>Like git's own {@code pre-commit} hook this is called for commits the user authors, and not
   * for revert or cherry-pick, which replay content that is already in the history.
   *
   * <p>Refusing the commit leaves the working tree and the index as they are, again as git's hook
   * behaves: files which were already staged stay staged.
   */
  HopGuiFileBeforeCommit(
      "Called before Hop GUI commits files to git (HopGuiFileBeforeCommitExtension)"),

  GetFieldsExtension("Get Fields dialog"),

  HopEnvironmentAfterInit(
      "Called after HopEnvironment.init() was called.  It allows you to add your own plugins and so on at this time."),

  HopGuiProjectAfterEnabled("Called after a project is enabled in Hop GUI"),

  /**
   * Called after a project (and optional lifecycle environment) is enabled. Payload is {@link
   * org.apache.hop.core.AttributesContext}: identity fields plus namespaced {@link
   * org.apache.hop.core.IAttributes} groups for optional plugins (marketplace, resource checks, …).
   * Thrown {@link org.apache.hop.core.exception.HopException} aborts enablement.
   */
  HopProjectEnvironmentAfterEnabled(
      "Called after a project/lifecycle environment is enabled (AttributesContext)"),

  /**
   * Called when the lifecycle environment dialog builds its tab folder so optional plugins can
   * contribute tabs. Payload is a GUI extension object (see ui module) that carries a mutable
   * {@link org.apache.hop.core.AttributesContext}.
   */
  HopGuiLifecycleEnvironmentDialogTabs(
      "Contribute tabs to the lifecycle environment dialog (AttributesContext)"),

  HopGuiGetControlSpaceSortOrderPrefix(
      "Gets a prefix to steer the sort order of variables when using CTRL-SPACE.  Defaults range from 900_ to 400_. Set prefixes in Map<String,String>"),

  /**
   * Open the marketplace so a missing plugin can be looked up and installed. Payload is the plugin
   * id to search for (String); blank or null opens the marketplace unfiltered. Only listened to
   * when the marketplace plugin is installed, so callers should check {@link
   * ExtensionPointMap#isRegistered(String)} before offering it.
   */
  HopGuiSearchMarketplace("Open the marketplace, searching for a plugin id (String)"),

  /**
   * Open or reuse an AI advisor session. Payload is {@code AiAdvisorOpenRequest}. Listened to by
   * {@code hop-tech-ai}; other plugins fire this instead of depending on that JAR.
   */
  HopGuiAiAdvisorOpenSession("Open an AI advisor session (AiAdvisorOpenRequest)"),

  HopImportStart("Executed at the start of the 'hop-import' command line tool"),
  HopImportTargetMetadataReady(
      "The import target metadata provider has been created (HopImportBase)"),
  HopImportRewriteMetadata(
      "Imported files and connections have been written; rewrite metadata names (HopImportBase)"),
  HopImportEnd("Executed at the end of the 'hop-import' command line tool"),
  HopImportCreateProject(
      "Register a project for an import target folder: {folder} or {folder, project name}"),
  ProjectHome("Calculates the home folder of a project: {project name, home folder}"),

  /**
   * Provide the project and environment operations to plugins that do not depend on the projects
   * plugin. Payload is {@link org.apache.hop.core.projects.ProjectsServiceLocator.Request}; the
   * projects plugin sets its {@link org.apache.hop.core.projects.IProjectsService}.
   */
  HopProjectsService("Provide the projects service (ProjectsServiceLocator.Request)"),

  /**
   * Provide plugin checks and installs to plugins that do not depend on the marketplace. Payload is
   * {@link org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator.Request}; the
   * marketplace sets its {@link org.apache.hop.core.plugins.installspec.IPluginInstallService}.
   */
  HopPluginInstallService(
      "Provide the plugin install service (PluginInstallServiceLocator.Request)"),

  /**
   * The native Spark engine asks for the submitter and staging store of a cluster type that another
   * plugin provides. Payload is {@code SparkClusterTarget}; the Databricks plugin answers for the
   * Databricks cluster type, so the Spark engine plugin does not depend on it.
   */
  SparkClusterTarget(
      "Provide the submitter and staging store of a native Spark cluster type (SparkClusterTarget)"),
  ;

  public String id;

  @Getter private final String description;

  @Getter private final Class<?> providedClass;

  HopExtensionPoint(String description) {
    this.id = name();
    this.description = description;
    this.providedClass = Object.class;
  }

  HopExtensionPoint(String id, String description, Class<?> providedClass) {
    this.id = id;
    this.description = description;
    this.providedClass = providedClass;
  }
}
