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

package org.apache.hop.reflection.pipeline.meta;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.reflection.pipeline.transform.PipelineLoggingMeta;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.file.pipeline.HopPipelineFileType;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.TableItem;

/**
 * Editor that allows you to change Pipeline Log metadata
 *
 * @see PipelineLog
 */
public class PipelineLogEditor extends MetadataEditor<PipelineLog> {
  private static final Class<?> PKG = PipelineLogEditor.class;

  private TextVar wName;
  private Button wEnabled;
  private Button wLoggingParentsOnly;
  private Button wFailParentOnLoggingFailure;
  private TextVar wFilename;
  private Combo wLogLevel;
  private Button wAtStart;
  private Button wAtEnd;
  private Button wPeriodic;
  private Label wlInterval;
  private TextVar wInterval;
  private Button wExcludeListed;
  private TableView wPipelines;

  public PipelineLogEditor(
      HopGui hopGui, MetadataManager<PipelineLog> manager, PipelineLog metadata) {
    super(hopGui, manager, metadata);
  }

  @Override
  public void createControl(Composite parent) {

    PropsUi props = PropsUi.getInstance();

    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin();

    Label wIcon = new Label(parent, SWT.RIGHT);
    wIcon.setImage(getImage());
    FormData fdlIcon = new FormData();
    fdlIcon.top = new FormAttachment(0, 0);
    fdlIcon.right = new FormAttachment(100, 0);
    wIcon.setLayoutData(fdlIcon);
    PropsUi.setLook(wIcon);

    // What's the name
    Label wlName = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlName);
    wlName.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Name.Label"));
    FormData fdlName = new FormData();
    fdlName.top = new FormAttachment(wIcon, margin);
    fdlName.left = new FormAttachment(0, 0);
    fdlName.right = new FormAttachment(middle, 0);
    wlName.setLayoutData(fdlName);
    wName =
        new TextVar(hopGui.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .asNameField(NamingSchemeTypes.HOP_METADATA);
    PropsUi.setLook(wName);
    FormData fdName = new FormData();
    fdName.top = new FormAttachment(wlName, 0, SWT.CENTER);
    fdName.left = new FormAttachment(middle, margin);
    fdName.right = new FormAttachment(100, 0);
    wName.setLayoutData(fdName);

    Label spacer = new Label(parent, SWT.HORIZONTAL | SWT.SEPARATOR);
    FormData fdSpacer = new FormData();
    fdSpacer.left = new FormAttachment(0, 0);
    fdSpacer.top = new FormAttachment(wName, 15);
    fdSpacer.right = new FormAttachment(100, 0);
    spacer.setLayoutData(fdSpacer);
    Control lastControl = spacer;

    // Enabled?
    //
    Label wlEnabled = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlEnabled);
    wlEnabled.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Enabled.Label"));
    FormData fdlEnabled = new FormData();
    fdlEnabled.left = new FormAttachment(0, 0);
    fdlEnabled.right = new FormAttachment(middle, 0);
    fdlEnabled.top = new FormAttachment(lastControl, margin);
    wlEnabled.setLayoutData(fdlEnabled);
    wEnabled = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wEnabled);
    FormData fdEnabled = new FormData();
    fdEnabled.left = new FormAttachment(middle, margin);
    fdEnabled.right = new FormAttachment(100, 0);
    fdEnabled.top = new FormAttachment(wlEnabled, 0, SWT.CENTER);
    wEnabled.setLayoutData(fdEnabled);
    lastControl = wlEnabled;

    // LoggingParentsOnly?
    //
    Label wlLoggingParentsOnly = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlLoggingParentsOnly);
    wlLoggingParentsOnly.setText(
        BaseMessages.getString(PKG, "PipelineLoggingEditor.LoggingParentsOnly.Label"));
    FormData fdlLoggingParentsOnly = new FormData();
    fdlLoggingParentsOnly.left = new FormAttachment(0, 0);
    fdlLoggingParentsOnly.right = new FormAttachment(middle, 0);
    fdlLoggingParentsOnly.top = new FormAttachment(lastControl, 2 * margin);
    wlLoggingParentsOnly.setLayoutData(fdlLoggingParentsOnly);
    wLoggingParentsOnly = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wLoggingParentsOnly);
    FormData fdLoggingParentsOnly = new FormData();
    fdLoggingParentsOnly.left = new FormAttachment(middle, margin);
    fdLoggingParentsOnly.right = new FormAttachment(100, 0);
    fdLoggingParentsOnly.top = new FormAttachment(wlLoggingParentsOnly, 0, SWT.CENTER);
    wLoggingParentsOnly.setLayoutData(fdLoggingParentsOnly);
    lastControl = wlLoggingParentsOnly;

    // FailParentOnLoggingFailure?
    //
    Label wlFailParentOnLoggingFailure = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlFailParentOnLoggingFailure);
    wlFailParentOnLoggingFailure.setText(
        BaseMessages.getString(PKG, "PipelineLoggingEditor.FailParentOnLoggingFailure.Label"));
    FormData fdlFailParentOnLoggingFailure = new FormData();
    fdlFailParentOnLoggingFailure.left = new FormAttachment(0, 0);
    fdlFailParentOnLoggingFailure.right = new FormAttachment(middle, 0);
    fdlFailParentOnLoggingFailure.top = new FormAttachment(lastControl, 2 * margin);
    wlFailParentOnLoggingFailure.setLayoutData(fdlFailParentOnLoggingFailure);
    wFailParentOnLoggingFailure = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wFailParentOnLoggingFailure);
    FormData fdFailParentOnLoggingFailure = new FormData();
    fdFailParentOnLoggingFailure.left = new FormAttachment(middle, margin);
    fdFailParentOnLoggingFailure.right = new FormAttachment(100, 0);
    fdFailParentOnLoggingFailure.top =
        new FormAttachment(wlFailParentOnLoggingFailure, 0, SWT.CENTER);
    wFailParentOnLoggingFailure.setLayoutData(fdFailParentOnLoggingFailure);
    lastControl = wlFailParentOnLoggingFailure;

    Label wlFilename = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlFilename);
    wlFilename.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Filename.Label"));
    FormData fdlFilename = new FormData();
    fdlFilename.left = new FormAttachment(0, 0);
    fdlFilename.right = new FormAttachment(middle, 0);
    fdlFilename.top = new FormAttachment(lastControl, 2 * margin);
    wlFilename.setLayoutData(fdlFilename);

    Button wbbFilename = new Button(parent, SWT.PUSH);
    PropsUi.setLook(wbbFilename);
    wbbFilename.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    FormData fdbbFilename = new FormData();
    fdbbFilename.right = new FormAttachment(100, 0);
    fdbbFilename.top = new FormAttachment(wlFilename, 0, SWT.CENTER);
    wbbFilename.setLayoutData(fdbbFilename);
    wbbFilename.addListener(SWT.Selection, e -> selectPipelineFilename(parent));

    Button wbnFilename = new Button(parent, SWT.PUSH);
    PropsUi.setLook(wbnFilename);
    wbnFilename.setText(BaseMessages.getString(PKG, "System.Button.New"));
    FormData fdbnFilename = new FormData();
    fdbnFilename.right = new FormAttachment(wbbFilename, -margin);
    fdbnFilename.top = new FormAttachment(wlFilename, 0, SWT.CENTER);
    wbnFilename.setLayoutData(fdbnFilename);
    wbnFilename.addListener(SWT.Selection, e -> createPipelineFile(parent));

    Button wboFilename = new Button(parent, SWT.PUSH);
    PropsUi.setLook(wboFilename);
    wboFilename.setText(BaseMessages.getString(PKG, "System.Button.Open"));
    FormData fdboFilename = new FormData();
    fdboFilename.right = new FormAttachment(wbnFilename, -margin);
    fdboFilename.top = new FormAttachment(wlFilename, 0, SWT.CENTER);
    wboFilename.setLayoutData(fdboFilename);
    wboFilename.addListener(SWT.Selection, e -> openPipelineFile(parent));

    wFilename = new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wFilename);
    FormData fdFilename = new FormData();
    fdFilename.left = new FormAttachment(middle, margin);
    fdFilename.right = new FormAttachment(wboFilename, -margin);
    fdFilename.top = new FormAttachment(wlFilename, 0, SWT.CENTER);
    wFilename.setLayoutData(fdFilename);
    lastControl = wlFilename;

    // The log level to run the logging pipeline at
    //
    Label wlLogLevel = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlLogLevel);
    wlLogLevel.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.LogLevel.Label"));
    FormData fdlLogLevel = new FormData();
    fdlLogLevel.left = new FormAttachment(0, 0);
    fdlLogLevel.right = new FormAttachment(middle, 0);
    fdlLogLevel.top = new FormAttachment(lastControl, 2 * margin);
    wlLogLevel.setLayoutData(fdlLogLevel);
    wLogLevel = new Combo(parent, SWT.SINGLE | SWT.READ_ONLY | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wLogLevel);
    wLogLevel.setItems(LogLevel.getLogLevelDescriptions());
    FormData fdLogLevel = new FormData();
    fdLogLevel.left = new FormAttachment(middle, margin);
    fdLogLevel.right = new FormAttachment(100, 0);
    fdLogLevel.top = new FormAttachment(wlLogLevel, 0, SWT.CENTER);
    wLogLevel.setLayoutData(fdLogLevel);
    lastControl = wlLogLevel;

    // Execute at start
    //
    Label wlAtStart = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlAtStart);
    wlAtStart.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.AtStart.Label"));
    FormData fdlAtStart = new FormData();
    fdlAtStart.left = new FormAttachment(0, 0);
    fdlAtStart.right = new FormAttachment(middle, 0);
    fdlAtStart.top = new FormAttachment(lastControl, margin);
    wlAtStart.setLayoutData(fdlAtStart);
    wAtStart = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wAtStart);
    FormData fdAtStart = new FormData();
    fdAtStart.left = new FormAttachment(middle, margin);
    fdAtStart.right = new FormAttachment(100, 0);
    fdAtStart.top = new FormAttachment(wlAtStart, 0, SWT.CENTER);
    wAtStart.setLayoutData(fdAtStart);
    lastControl = wlAtStart;

    // Execute at end
    //
    Label wlAtEnd = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlAtEnd);
    wlAtEnd.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.AtEnd.Label"));
    FormData fdlAtEnd = new FormData();
    fdlAtEnd.left = new FormAttachment(0, 0);
    fdlAtEnd.right = new FormAttachment(middle, 0);
    fdlAtEnd.top = new FormAttachment(lastControl, 2 * margin);
    wlAtEnd.setLayoutData(fdlAtEnd);
    wAtEnd = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wAtEnd);
    FormData fdAtEnd = new FormData();
    fdAtEnd.left = new FormAttachment(middle, margin);
    fdAtEnd.right = new FormAttachment(100, 0);
    fdAtEnd.top = new FormAttachment(wlAtEnd, 0, SWT.CENTER);
    wAtEnd.setLayoutData(fdAtEnd);
    lastControl = wlAtEnd;

    // Execute periodically
    //
    Label wlPeriodic = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlPeriodic);
    wlPeriodic.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Periodic.Label"));
    FormData fdlPeriodic = new FormData();
    fdlPeriodic.left = new FormAttachment(0, 0);
    fdlPeriodic.right = new FormAttachment(middle, 0);
    fdlPeriodic.top = new FormAttachment(lastControl, 2 * margin);
    wlPeriodic.setLayoutData(fdlPeriodic);
    wPeriodic = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wPeriodic);
    FormData fdPeriodic = new FormData();
    fdPeriodic.left = new FormAttachment(middle, margin);
    fdPeriodic.right = new FormAttachment(100, 0);
    fdPeriodic.top = new FormAttachment(wlPeriodic, 0, SWT.CENTER);
    wPeriodic.setLayoutData(fdPeriodic);
    lastControl = wlPeriodic;

    // Execute periodically
    //
    wlInterval = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlInterval);
    wlInterval.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Interval.Label"));
    FormData fdlInterval = new FormData();
    fdlInterval.left = new FormAttachment(0, 0);
    fdlInterval.right = new FormAttachment(middle, 0);
    fdlInterval.top = new FormAttachment(lastControl, 2 * margin);
    wlInterval.setLayoutData(fdlInterval);
    wInterval = new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wInterval);
    FormData fdInterval = new FormData();
    fdInterval.left = new FormAttachment(middle, margin);
    fdInterval.right = new FormAttachment(100, 0);
    fdInterval.top = new FormAttachment(wlInterval, 0, SWT.CENTER);
    wInterval.setLayoutData(fdInterval);
    wInterval.addListener(SWT.Selection, this::enableFields);
    lastControl = wlInterval;

    // The locations in a table view:
    //
    Label wlSources = new Label(parent, SWT.LEFT);
    PropsUi.setLook(wlSources);
    wlSources.setText(BaseMessages.getString(PKG, "PipelineLoggingEditor.Sources.Label"));
    FormData fdlSources = new FormData();
    fdlSources.left = new FormAttachment(0, 0);
    fdlSources.right = new FormAttachment(100, 0);
    fdlSources.top = new FormAttachment(lastControl, 2 * margin);
    wlSources.setLayoutData(fdlSources);
    lastControl = wlSources;

    // Exclude the listed pipelines instead of logging only those?
    //
    wExcludeListed = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wExcludeListed);
    wExcludeListed.setText(
        BaseMessages.getString(PKG, "PipelineLoggingEditor.ExcludeListed.Label"));
    FormData fdExcludeListed = new FormData();
    fdExcludeListed.left = new FormAttachment(0, 0);
    fdExcludeListed.top = new FormAttachment(lastControl, margin);
    wExcludeListed.setLayoutData(fdExcludeListed);
    lastControl = wExcludeListed;

    ColumnInfo[] columns = {
      new ColumnInfo(
          BaseMessages.getString(PKG, "PipelineLoggingEditor.SourcesTable.Column.Pipeline"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false,
          false),
    };
    wPipelines =
        new TableView(
            manager.getVariables(), parent, SWT.BORDER, columns, 0, e -> setChanged(), props);
    FormData fdSources = new FormData();
    fdSources.left = new FormAttachment(0, 0);
    fdSources.top = new FormAttachment(lastControl, margin);
    fdSources.right = new FormAttachment(100, 0);
    fdSources.bottom = new FormAttachment(100, 0);
    wPipelines.setLayoutData(fdSources);

    setWidgetsContent();

    // Add listener to detect change after loading data
    Listener modifyListener = e -> setChanged();
    wName.addListener(SWT.Modify, modifyListener);
    wEnabled.addListener(SWT.Selection, modifyListener);
    wLoggingParentsOnly.addListener(SWT.Selection, modifyListener);
    wFailParentOnLoggingFailure.addListener(SWT.Selection, modifyListener);
    wFilename.addListener(SWT.Modify, modifyListener);
    wLogLevel.addListener(SWT.Modify, modifyListener);
    wAtStart.addListener(SWT.Selection, modifyListener);
    wAtEnd.addListener(SWT.Selection, modifyListener);
    wPeriodic.addListener(SWT.Selection, modifyListener);
    wInterval.addListener(SWT.Modify, modifyListener);
    wExcludeListed.addListener(SWT.Selection, modifyListener);
  }

  /**
   * Create a new pipeline file: ask the user for a name. Add a standard transform and a dummy to
   * show how it works.
   *
   * @param parent
   */
  private void createPipelineFile(Composite parent) {
    try {
      PipelineMeta pipelineMeta = new PipelineMeta();

      // Add a Pipeline Logging transform...
      //
      PipelineLoggingMeta pipelineLoggingMeta = new PipelineLoggingMeta();
      pipelineLoggingMeta.setLoggingTransforms(true);
      TransformMeta pipelineLogging = new TransformMeta("Pipeline Logging", pipelineLoggingMeta);
      pipelineLogging.setLocation(200, 150);
      pipelineMeta.addTransform(pipelineLogging);

      // Add a dummy
      //
      DummyMeta dummyMeta = new DummyMeta();
      TransformMeta dummy = new TransformMeta("Save logging here", dummyMeta);
      dummy.setLocation(500, 150);
      pipelineMeta.addTransform(dummy);

      // Add a hop between both transforms...
      //
      pipelineMeta.addPipelineHop(new PipelineHopMeta(pipelineLogging, dummy));

      // Save it...
      //
      HopPipelineFileType<PipelineMeta> type = new HopPipelineFileType<>();
      String filename =
          BaseDialog.presentFileDialog(
              true, // save
              parent.getShell(),
              wFilename,
              manager.getVariables(),
              type.getFilterExtensions(),
              type.getFilterNames(),
              true);
      if (filename != null) {
        // User specified a pipeline filename
        //
        String realFilename = manager.getVariables().resolve(filename);
        pipelineMeta.setFilename(realFilename);
        pipelineMeta.clearChanged();

        // Open it in the Hop GUI
        //
        HopGui.getExplorerPerspective().addPipeline(pipelineMeta);

        // Switch to the perspective
        //
        HopGui.getExplorerPerspective().activate();

        // Save the file
        hopGui.fileDelegate.fileSave();
      }
    } catch (Exception e) {
      new ErrorDialog(parent.getShell(), "Error", "Error creating pipeline", e);
    }
  }

  /**
   * Open the specified file
   *
   * @param parent
   */
  private void openPipelineFile(Composite parent) {
    try {
      String filename = manager.getVariables().resolve(wFilename.getText());
      if (StringUtils.isNotEmpty(filename)) {
        hopGui.fileDelegate.fileOpen(filename);
      }
    } catch (Exception e) {
      new ErrorDialog(parent.getShell(), "Error", "Error creating pipeline", e);
    }
  }

  private void selectPipelineFilename(Composite parent) {
    HopPipelineFileType<?> type = new HopPipelineFileType<>();
    BaseDialog.presentFileDialog(
        parent.getShell(),
        wFilename,
        manager.getVariables(),
        type.getFilterExtensions(),
        type.getFilterNames(),
        true);
  }

  private void enableFields(Event event) {
    boolean intervalEnabled = wPeriodic.getSelection();
    wlInterval.setEnabled(intervalEnabled);
    wInterval.setEnabled(intervalEnabled);
  }

  @Override
  public void setWidgetsContent() {
    PipelineLog pl = getMetadata();

    wName.setText(Const.NVL(pl.getName(), ""));
    wEnabled.setSelection(pl.isEnabled());
    wLoggingParentsOnly.setSelection(pl.isLoggingParentsOnly());
    wFailParentOnLoggingFailure.setSelection(pl.isFailParentOnLoggingFailure());
    wFilename.setText(Const.NVL(pl.getPipelineFilename(), ""));
    wLogLevel.setText(pl.getLogLevel().getDescription());
    wAtStart.setSelection(pl.isExecutingAtStart());
    wAtEnd.setSelection(pl.isExecutingAtEnd());
    wPeriodic.setSelection(pl.isExecutingPeriodically());
    wInterval.setText(Const.NVL(pl.getIntervalInSeconds(), ""));
    wExcludeListed.setSelection(pl.isExcludeListedPipelines());
    wPipelines.removeAll();
    List<PipelineToLogLocation> pipelinesToLog = pl.getPipelinesToLog();
    for (PipelineToLogLocation pipelineToLog : pipelinesToLog) {
      TableItem item = new TableItem(wPipelines.table, SWT.NONE);
      item.setText(1, Const.NVL(pipelineToLog.getPipelineToLogFilename(), ""));
    }
    wPipelines.setRowNums();
    wPipelines.optimizeTableView();
  }

  @Override
  public void getWidgetsContent(PipelineLog pl) {
    pl.setName(wName.getText());
    pl.setEnabled(wEnabled.getSelection());
    pl.setLoggingParentsOnly(wLoggingParentsOnly.getSelection());
    pl.setFailParentOnLoggingFailure(wFailParentOnLoggingFailure.getSelection());
    pl.setPipelineFilename(wFilename.getText());
    pl.setLogLevel(LogLevel.lookupDescription(wLogLevel.getText()));
    pl.setExecutingAtStart(wAtStart.getSelection());
    pl.setExecutingAtEnd(wAtEnd.getSelection());
    pl.setExecutingPeriodically(wPeriodic.getSelection());
    pl.setIntervalInSeconds(wInterval.getText());
    pl.setExcludeListedPipelines(wExcludeListed.getSelection());
    List<PipelineToLogLocation> locations = new ArrayList<>();
    List<TableItem> items = wPipelines.getNonEmptyItems();
    for (TableItem item : items) {
      String filename = item.getText(1);
      locations.add(new PipelineToLogLocation(filename));
    }
    pl.setPipelinesToLog(locations);
  }

  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }
}
