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

package org.apache.hop.ui.workflow.config;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.server.loadbalance.ILoadBalancingRunConfiguration;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationWidgets;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.MetaSelectionLine;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.server.loadbalance.LoadBalancingRunConfigurationWidgets;
import org.apache.hop.workflow.config.IWorkflowEngineRunConfiguration;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEnginePluginType;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Text;

@GuiPlugin(
    description = "This dialog allows you to configure the various workflow run configurations")
/**
 * The dialog for metadata object WorkflowRunConfiguration Don't move this class around as it's
 * sync'ed with the WorkflowRunConfiguration package to find the dialog.
 */
public class WorkflowRunConfigurationEditor extends MetadataEditor<WorkflowRunConfiguration> {

  private static final Class<?> PKG = WorkflowRunConfigurationEditor.class;

  private final WorkflowRunConfiguration runConfiguration;
  private final WorkflowRunConfiguration workingConfiguration;

  private TextVar wName;
  private Text wDescription;
  private Button wDefault;
  private Button wLogDescriptionAtStart;
  private MetaSelectionLine<ExecutionInfoLocation> wExecutionInfoLocation;
  private MetaSelectionLine<LineageSink> wLineageSink;
  private ComboVar wPluginType;

  private Composite wPluginSpecificComp;
  private ScrolledComposite wsPluginSpecificComp;
  private GuiCompositeWidgets guiCompositeWidgets;
  private LoadBalancingRunConfigurationWidgets loadBalancingWidgets;
  private OpenTelemetryRunConfigurationWidgets openTelemetryWidgets;

  private Map<String, IWorkflowEngineRunConfiguration> metaMap;

  private final Listener modifyListener = e -> setChanged();

  /**
   * @param manager The metadata manager
   * @param runConfiguration The object to edit
   */
  public WorkflowRunConfigurationEditor(
      HopGui hopGui,
      MetadataManager<WorkflowRunConfiguration> manager,
      WorkflowRunConfiguration runConfiguration) {
    super(hopGui, manager, runConfiguration);

    this.runConfiguration = runConfiguration;
    this.workingConfiguration = new WorkflowRunConfiguration(runConfiguration);

    metaMap = populateMetaMap();
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      metaMap.put(
          workingConfiguration.getEngineRunConfiguration().getEnginePluginName(),
          workingConfiguration.getEngineRunConfiguration());
    }
  }

  private Map<String, IWorkflowEngineRunConfiguration> populateMetaMap() {
    metaMap = new HashMap<>();
    List<IPlugin> plugins = PluginRegistry.getInstance().getPlugins(WorkflowEnginePluginType.class);
    for (IPlugin plugin : plugins) {
      try {
        IWorkflowEngine<?> engine =
            PluginRegistry.getInstance().loadClass(plugin, IWorkflowEngine.class);

        // Get the default run configuration for the engine.
        //
        IWorkflowEngineRunConfiguration engineRunConfiguration =
            engine.createDefaultWorkflowEngineRunConfiguration();
        engineRunConfiguration.setEnginePluginId(plugin.getIds()[0]);
        engineRunConfiguration.setEnginePluginName(plugin.getName());

        metaMap.put(engineRunConfiguration.getEnginePluginName(), engineRunConfiguration);
      } catch (Exception e) {
        HopGui.getInstance()
            .getLog()
            .logError("Error instantiating workflow run configuration plugin", e);
      }
    }

    return metaMap;
  }

  @Override
  public void createControl(Composite parent) {
    PropsUi props = PropsUi.getInstance();
    // Create a tabbed interface instead of the confusing left hand side options
    // This will make it more conforming the rest.
    //

    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin();

    // The generic widgets: name, description and workflow engine type
    //
    // What's the name
    //
    wName =
        createNameField(
            parent,
            BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.name"),
            middle,
            margin);
    Control lastControl = wName;

    Label wlDescription = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlDescription);
    wlDescription.setText(
        BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.Description"));
    FormData fdlDescription = new FormData();
    fdlDescription.top = new FormAttachment(lastControl, margin);
    fdlDescription.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlDescription.right = new FormAttachment(middle, -margin);
    wlDescription.setLayoutData(fdlDescription);
    wDescription = new Text(parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wDescription);
    FormData fdDescription = new FormData();
    fdDescription.top = new FormAttachment(wlDescription, 0, SWT.CENTER);
    fdDescription.left = new FormAttachment(middle, 0); // To the right of the label
    fdDescription.right = new FormAttachment(100, 0);
    wDescription.setLayoutData(fdDescription);
    lastControl = wDescription;

    Label wlDefault = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlDefault);
    wlDefault.setText(BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.Default"));
    FormData fdlDefault = new FormData();
    fdlDefault.top = new FormAttachment(lastControl, margin);
    fdlDefault.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlDefault.right = new FormAttachment(middle, -margin);
    wlDefault.setLayoutData(fdlDefault);
    wDefault = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wDefault);
    FormData fdDefault = new FormData();
    fdDefault.top = new FormAttachment(wlDefault, 0, SWT.CENTER);
    fdDefault.left = new FormAttachment(middle, 0); // To the right of the label
    fdDefault.right = new FormAttachment(100, 0);
    wDefault.setLayoutData(fdDefault);
    lastControl = wlDefault;

    Label wlLogDescription = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlLogDescription);
    wlLogDescription.setText(
        BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.LogDescriptionAtStart"));
    FormData fdlLogDescription = new FormData();
    fdlLogDescription.top = new FormAttachment(lastControl, margin);
    fdlLogDescription.left = new FormAttachment(0, 0);
    fdlLogDescription.right = new FormAttachment(middle, -margin);
    wlLogDescription.setLayoutData(fdlLogDescription);
    wLogDescriptionAtStart = new Button(parent, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wLogDescriptionAtStart);
    FormData fdLogDescription = new FormData();
    fdLogDescription.top = new FormAttachment(wlLogDescription, 0, SWT.CENTER);
    fdLogDescription.left = new FormAttachment(middle, 0);
    fdLogDescription.right = new FormAttachment(100, 0);
    wLogDescriptionAtStart.setLayoutData(fdLogDescription);
    lastControl = wlLogDescription;

    // Which location should the execution information go to?
    //
    wExecutionInfoLocation =
        new MetaSelectionLine<>(
            manager.getVariables(),
            manager.getMetadataProvider(),
            ExecutionInfoLocation.class,
            parent,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER,
            BaseMessages.getString(
                PKG, "WorkflowRunConfigurationDialog.label.ExecutionInfoLocation"),
            BaseMessages.getString(
                PKG, "WorkflowRunConfigurationDialog.toolTip.ExecutionInfoLocation"),
            false,
            true);
    FormData fdExecutionInfoLocation = new FormData();
    fdExecutionInfoLocation.top = new FormAttachment(lastControl, margin);
    fdExecutionInfoLocation.left = new FormAttachment(0, 0); // To the right of the label
    fdExecutionInfoLocation.right = new FormAttachment(100, 0);
    wExecutionInfoLocation.setLayoutData(fdExecutionInfoLocation);
    lastControl = wExecutionInfoLocation;

    // Which lineage sink do the runs report their lineage to?
    //
    wLineageSink =
        new MetaSelectionLine<>(
            manager.getVariables(),
            manager.getMetadataProvider(),
            LineageSink.class,
            parent,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER,
            BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.LineageSink"),
            BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.toolTip.LineageSink"),
            false,
            true);
    FormData fdLineageSink = new FormData();
    fdLineageSink.top = new FormAttachment(lastControl, margin);
    fdLineageSink.left = new FormAttachment(0, 0);
    fdLineageSink.right = new FormAttachment(100, 0);
    wLineageSink.setLayoutData(fdLineageSink);
    lastControl = wLineageSink;

    // What's the type of engine?
    //
    Label wlPluginType = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlPluginType);
    wlPluginType.setText(
        BaseMessages.getString(PKG, "WorkflowRunConfigurationDialog.label.EngineType"));
    FormData fdlPluginType = new FormData();
    fdlPluginType.top = new FormAttachment(lastControl, margin);
    fdlPluginType.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlPluginType.right = new FormAttachment(middle, -margin);
    wlPluginType.setLayoutData(fdlPluginType);
    wPluginType = new ComboVar(manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wPluginType);
    wPluginType.setItems(getPluginTypes());
    FormData fdPluginType = new FormData();
    fdPluginType.top = new FormAttachment(wlPluginType, 0, SWT.CENTER);
    fdPluginType.left = new FormAttachment(middle, 0); // To the right of the label
    fdPluginType.right = new FormAttachment(100, 0);
    wPluginType.setLayoutData(fdPluginType);
    lastControl = wPluginType;

    // Add a composite area
    //
    // The standard area is bounded: a scrolled composite keeps the plugin widgets (including
    // the OpenTelemetry group) reachable when the editor dialog is short.
    //
    ScrolledComposite wsPluginSpecificComp =
        new ScrolledComposite(parent, SWT.V_SCROLL | SWT.H_SCROLL);
    wsPluginSpecificComp.setLayout(new FillLayout());
    FormData fdsPluginSpecificComp = new FormData();
    fdsPluginSpecificComp.left = new FormAttachment(0, 0);
    fdsPluginSpecificComp.right = new FormAttachment(100, 0);
    fdsPluginSpecificComp.top = new FormAttachment(lastControl, margin);
    fdsPluginSpecificComp.bottom = new FormAttachment(100, 0);
    wsPluginSpecificComp.setLayoutData(fdsPluginSpecificComp);
    this.wsPluginSpecificComp = wsPluginSpecificComp;

    wPluginSpecificComp = new Composite(wsPluginSpecificComp, SWT.BACKGROUND);
    PropsUi.setLook(wPluginSpecificComp);
    wPluginSpecificComp.setLayout(new FormLayout());
    wsPluginSpecificComp.setContent(wPluginSpecificComp);
    wsPluginSpecificComp.setExpandHorizontal(true);
    wsPluginSpecificComp.setExpandVertical(true);

    // Add the plugin specific widgets
    //
    addGuiCompositeWidgets();

    setWidgetsContent();

    // Some widget set changed
    resetChanged();

    // Add listeners...
    //
    wName.addListener(SWT.Modify, modifyListener);
    wDescription.addListener(SWT.Modify, modifyListener);
    wDefault.addListener(SWT.Selection, modifyListener);
    wLogDescriptionAtStart.addListener(SWT.Selection, modifyListener);
    wPluginType.addListener(SWT.Modify, modifyListener);
    wPluginType.addListener(SWT.Modify, e -> changeConnectionType());
    wExecutionInfoLocation.getComboWidget().addListener(SWT.Modify, modifyListener);
    wExecutionInfoLocation.getComboWidget().addListener(SWT.Selection, modifyListener);
    wLineageSink.getComboWidget().addListener(SWT.Modify, modifyListener);
    wLineageSink.getComboWidget().addListener(SWT.Selection, modifyListener);
  }

  private void addGuiCompositeWidgets() {

    // Remove existing widgets
    //
    for (Control child : wPluginSpecificComp.getChildren()) {
      child.dispose();
    }
    guiCompositeWidgets = null;
    loadBalancingWidgets = null;
    openTelemetryWidgets = null;

    // Now add the run configuration plugin specific widgets
    //
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      guiCompositeWidgets = new GuiCompositeWidgets(manager.getVariables());
      if (workingConfiguration.getEngineRunConfiguration()
          instanceof ILoadBalancingRunConfiguration) {
        loadBalancingWidgets =
            new LoadBalancingRunConfigurationWidgets(
                manager.getVariables(), manager.getMetadataProvider());
        loadBalancingWidgets.registerServersGroup(guiCompositeWidgets, e -> setChanged());
      }
      openTelemetryWidgets =
          new OpenTelemetryRunConfigurationWidgets(
              manager.getVariables(), manager.getMetadataProvider());
      openTelemetryWidgets.registerOpenTelemetryGroup(guiCompositeWidgets, e -> setChanged());
      guiCompositeWidgets.createCompositeWidgets(
          workingConfiguration.getEngineRunConfiguration(),
          null,
          wPluginSpecificComp,
          WorkflowRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
          null);
      guiCompositeWidgets.setWidgetsListener(
          new GuiCompositeWidgetsAdapter() {
            @Override
            public void widgetModified(
                GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
              setChanged();
            }
          });
    }
  }

  private final AtomicBoolean busyChangingPluginType = new AtomicBoolean(false);

  private void changeConnectionType() {

    if (busyChangingPluginType.get()) {
      return;
    }
    busyChangingPluginType.set(true);

    // Capture any information on the widgets
    //
    getWidgetsContent(workingConfiguration);

    // Save the state of this type so we can switch back and forth
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      metaMap.put(
          workingConfiguration.getEngineRunConfiguration().getEnginePluginName(),
          workingConfiguration.getEngineRunConfiguration());
    }

    changeWorkingEngineConfiguration(workingConfiguration);

    // Add the plugin widgets
    //
    addGuiCompositeWidgets();

    // Put the data back
    //
    setWidgetsContent();

    busyChangingPluginType.set(false);
  }

  @Override
  public void save() throws HopException {
    changeWorkingEngineConfiguration(runConfiguration);

    // Make this the exclusive default when the default flag is set (issue #2753).
    getWidgetsContent(getMetadata());
    if (getMetadata().isDefaultSelection()) {
      WorkflowRunConfiguration.clearDefaultFlagFromOthers(
          manager.getMetadataProvider(), getMetadata().getName());
    }

    super.save();
  }

  @Override
  public void refreshOnDialogActivate() {
    try {
      wExecutionInfoLocation.fillItems();
      wLineageSink.fillItems();
      if (loadBalancingWidgets != null) {
        loadBalancingWidgets.refreshServerNames();
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error refreshing execution information locations", e);
    }
  }

  @Override
  public void setWidgetsContent() {

    wName.setText(Const.NVL(workingConfiguration.getName(), ""));
    wDescription.setText(Const.NVL(workingConfiguration.getDescription(), ""));
    wDefault.setSelection(workingConfiguration.isDefaultSelection());
    wLogDescriptionAtStart.setSelection(workingConfiguration.isLogDescriptionAtStart());
    try {
      wExecutionInfoLocation.fillItems();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(), "Error", "Error getting the list of execution information locations", e);
    }
    wExecutionInfoLocation.setText(
        Const.NVL(workingConfiguration.getExecutionInfoLocationName(), ""));
    try {
      wLineageSink.fillItems();
    } catch (Exception e) {
      new ErrorDialog(getShell(), "Error", "Error getting the list of lineage sinks", e);
    }
    wLineageSink.setText(Const.NVL(workingConfiguration.getLineageSinkName(), ""));
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      wPluginType.setText(
          Const.NVL(workingConfiguration.getEngineRunConfiguration().getEnginePluginName(), ""));
      if (guiCompositeWidgets != null) {
        guiCompositeWidgets.setWidgetsContents(
            workingConfiguration.getEngineRunConfiguration(),
            wPluginSpecificComp,
            WorkflowRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
      }
      if (loadBalancingWidgets != null
          && workingConfiguration.getEngineRunConfiguration()
              instanceof ILoadBalancingRunConfiguration loadBalancing) {
        loadBalancingWidgets.setServers(loadBalancing);
      }
      if (openTelemetryWidgets != null) {
        openTelemetryWidgets.load(workingConfiguration.getConfigurationVariables());
      }
    } else {
      wPluginType.setText("");
    }

    // Size the scroll area to its content after the plugin widgets (and the OTel group) are
    // rebuilt, also when the engine type was switched.
    //
    if (wsPluginSpecificComp != null && !wsPluginSpecificComp.isDisposed()) {
      wsPluginSpecificComp.setMinWidth(
          wPluginSpecificComp.computeSize(SWT.DEFAULT, SWT.DEFAULT, true).x);
      wsPluginSpecificComp.setMinHeight(
          wPluginSpecificComp.computeSize(SWT.DEFAULT, SWT.DEFAULT, true).y);
      wPluginSpecificComp.layout(true, true);
      wPluginSpecificComp.pack();
    }
  }

  @Override
  public void getWidgetsContent(WorkflowRunConfiguration meta) {

    meta.setName(wName.getText());
    meta.setDescription(wDescription.getText());
    meta.setDefaultSelection(wDefault.getSelection());
    meta.setLogDescriptionAtStart(wLogDescriptionAtStart.getSelection());
    meta.setExecutionInfoLocationName(wExecutionInfoLocation.getText());
    meta.setLineageSinkName(wLineageSink.getText());

    // Get the plugin specific information from the widgets on the screen
    //
    if (meta.getEngineRunConfiguration() != null
        && guiCompositeWidgets != null
        && !guiCompositeWidgets.getWidgetsMap().isEmpty()) {
      guiCompositeWidgets.getWidgetsContents(
          meta.getEngineRunConfiguration(), WorkflowRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
    }
    if (loadBalancingWidgets != null
        && meta.getEngineRunConfiguration()
            instanceof ILoadBalancingRunConfiguration loadBalancing) {
      loadBalancingWidgets.getServers(loadBalancing);
    }
    if (openTelemetryWidgets != null) {
      openTelemetryWidgets.apply(workingConfiguration.getConfigurationVariables());
    }
    // Engine switches flush into the deep working copy and reload the projection. Commit that
    // complete list, not just the keys still marked dirty since the last widget rebuild.
    if (meta != workingConfiguration) {
      final var copy = new ArrayList<DescribedVariable>();
      for (final var variable : workingConfiguration.getConfigurationVariables()) {
        copy.add(new DescribedVariable(variable));
      }
      meta.setConfigurationVariables(copy);
    }
  }

  private void changeWorkingEngineConfiguration(WorkflowRunConfiguration meta) {
    String pluginName = wPluginType.getText();
    IWorkflowEngineRunConfiguration engineRunConfiguration = metaMap.get(pluginName);
    if (engineRunConfiguration != null) {
      // Switch to the right plugin type
      //
      meta.setEngineRunConfiguration(engineRunConfiguration);
    } else {
      meta.setEngineRunConfiguration(null);
    }
  }

  private String[] getPluginTypes() {
    PluginRegistry registry = PluginRegistry.getInstance();
    List<IPlugin> plugins = registry.getPlugins(WorkflowEnginePluginType.class);
    String[] types = new String[plugins.size()];
    for (int i = 0; i < types.length; i++) {
      types[i] = plugins.get(i).getName();
    }
    Arrays.sort(types, String.CASE_INSENSITIVE_ORDER);
    return types;
  }
}
