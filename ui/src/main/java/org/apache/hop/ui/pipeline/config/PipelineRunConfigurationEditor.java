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

package org.apache.hop.ui.pipeline.config;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.profiling.ExecutionDataProfile;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEnginePluginType;
import org.apache.hop.server.loadbalance.ILoadBalancingRunConfiguration;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationWidgets;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.IGuiPluginCompositeWidgetsListener;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.MetaSelectionLine;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.server.loadbalance.LoadBalancingRunConfigurationWidgets;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;

@GuiPlugin(
    description = "This dialog allows you to configure the various pipeline run configurations")
/**
 * The editor for metadata object PipelineRunConfiguration Don't move this class around as it's
 * sync'ed with the PipelineRunConfiguration package to find the dialog.
 */
public class PipelineRunConfigurationEditor extends MetadataEditor<PipelineRunConfiguration> {
  private static final Class<?> PKG = PipelineRunConfigurationEditor.class;

  private final PipelineRunConfiguration runConfiguration;
  private final PipelineRunConfiguration workingConfiguration;

  private TextVar wName;
  private Text wDescription;
  private Button wDefault;
  private Button wLogDescriptionAtStart;
  private MetaSelectionLine<ExecutionInfoLocation> wExecutionInfoLocation;
  private MetaSelectionLine<ExecutionDataProfile> wProfile;
  private MetaSelectionLine<LineageSink> wLineageSink;
  private ComboVar wPluginType;

  private Composite wPluginSpecificComp;
  private ScrolledComposite wsPluginSpecificComp;
  private GuiCompositeWidgets guiCompositeWidgets;
  private IPipelineEngineRunConfiguration engineListenerConfiguration;
  private IGuiPluginCompositeWidgetsListener engineListener;
  private LoadBalancingRunConfigurationWidgets loadBalancingWidgets;
  private OpenTelemetryRunConfigurationWidgets openTelemetryWidgets;

  private Map<String, IPipelineEngineRunConfiguration> metaMap;
  private TableView wVariables;

  /**
   * @param hopGui
   * @param manager
   * @param runConfiguration The object to edit
   */
  public PipelineRunConfigurationEditor(
      HopGui hopGui,
      MetadataManager<PipelineRunConfiguration> manager,
      PipelineRunConfiguration runConfiguration) {
    super(hopGui, manager, runConfiguration);

    this.runConfiguration = runConfiguration;
    this.workingConfiguration = new PipelineRunConfiguration(runConfiguration);
    metaMap = populateMetaMap();
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      metaMap.put(
          workingConfiguration.getEngineRunConfiguration().getEnginePluginName(),
          workingConfiguration.getEngineRunConfiguration());
    }
  }

  private Map<String, IPipelineEngineRunConfiguration> populateMetaMap() {
    metaMap = new HashMap<>();
    List<IPlugin> plugins = PluginRegistry.getInstance().getPlugins(PipelineEnginePluginType.class);
    for (IPlugin plugin : plugins) {
      try {
        IPipelineEngine<?> engine =
            PluginRegistry.getInstance().loadClass(plugin, IPipelineEngine.class);

        // Get the default run configuration for the engine.
        //
        IPipelineEngineRunConfiguration engineRunConfiguration =
            engine.createDefaultPipelineEngineRunConfiguration();
        engineRunConfiguration.setEnginePluginId(plugin.getIds()[0]);
        engineRunConfiguration.setEnginePluginName(plugin.getName());

        metaMap.put(engineRunConfiguration.getEnginePluginName(), engineRunConfiguration);
      } catch (Exception e) {
        HopGui.getInstance()
            .getLog()
            .logError("Error instantiating pipeline run configuration plugin", e);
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

    FormLayout formLayout = new FormLayout();
    formLayout.marginWidth = PropsUi.getFormMargin();
    formLayout.marginHeight = PropsUi.getFormMargin();

    CTabFolder wTabFolder = new CTabFolder(parent, SWT.BORDER);
    PropsUi.setLook(wTabFolder);

    CTabItem wMainTab = new CTabItem(wTabFolder, SWT.NONE);
    wMainTab.setFont(GuiResource.getInstance().getFontDefault());
    wMainTab.setText(
        BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.MainTab.TabTitle"));
    wMainTab.setImage(GuiResource.getInstance().getImageRun());

    ScrolledComposite wMainSComp = new ScrolledComposite(wTabFolder, SWT.V_SCROLL | SWT.H_SCROLL);
    wMainSComp.setLayout(new FillLayout());

    Composite wMainComp = new Composite(wMainSComp, SWT.NONE);
    PropsUi.setLook(wMainComp);

    FormLayout mainLayout = new FormLayout();
    mainLayout.marginWidth = 3;
    mainLayout.marginHeight = 3;
    wMainComp.setLayout(mainLayout);

    // The generic widgets: name, description and pipeline engine type
    //
    // What's the name
    //
    wName =
        createNameField(
            wMainComp,
            BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.name"),
            middle,
            margin);
    Control lastControl = wName;

    Label wlDescription = new Label(wMainComp, SWT.RIGHT);
    PropsUi.setLook(wlDescription);
    wlDescription.setText(
        BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.Description"));
    FormData fdlDescription = new FormData();
    fdlDescription.top = new FormAttachment(lastControl, margin);
    fdlDescription.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlDescription.right = new FormAttachment(middle, -margin);
    wlDescription.setLayoutData(fdlDescription);
    wDescription = new Text(wMainComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wDescription);
    FormData fdDescription = new FormData();
    fdDescription.top = new FormAttachment(wlDescription, 0, SWT.CENTER);
    fdDescription.left = new FormAttachment(middle, 0); // To the right of the label
    fdDescription.right = new FormAttachment(100, 0);
    wDescription.setLayoutData(fdDescription);
    lastControl = wDescription;

    Label wlDefault = new Label(wMainComp, SWT.RIGHT);
    PropsUi.setLook(wlDefault);
    wlDefault.setText(BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.Default"));
    FormData fdlDefault = new FormData();
    fdlDefault.top = new FormAttachment(lastControl, margin);
    fdlDefault.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlDefault.right = new FormAttachment(middle, -margin);
    wlDefault.setLayoutData(fdlDefault);
    wDefault = new Button(wMainComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wDefault);
    FormData fdDefault = new FormData();
    fdDefault.top = new FormAttachment(wlDefault, 0, SWT.CENTER);
    fdDefault.left = new FormAttachment(middle, 0); // To the right of the label
    fdDefault.right = new FormAttachment(100, 0);
    wDefault.setLayoutData(fdDefault);
    lastControl = wlDefault;

    Label wlLogDescription = new Label(wMainComp, SWT.RIGHT);
    PropsUi.setLook(wlLogDescription);
    wlLogDescription.setText(
        BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.LogDescriptionAtStart"));
    FormData fdlLogDescription = new FormData();
    fdlLogDescription.top = new FormAttachment(lastControl, margin);
    fdlLogDescription.left = new FormAttachment(0, 0);
    fdlLogDescription.right = new FormAttachment(middle, -margin);
    wlLogDescription.setLayoutData(fdlLogDescription);
    wLogDescriptionAtStart = new Button(wMainComp, SWT.CHECK | SWT.LEFT);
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
            wMainComp,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER,
            BaseMessages.getString(
                PKG, "PipelineRunConfigurationDialog.label.ExecutionInfoLocation"),
            BaseMessages.getString(
                PKG, "PipelineRunConfigurationDialog.toolTip.ExecutionInfoLocation"));
    FormData fdExecutionInfoLocation = new FormData();
    fdExecutionInfoLocation.top = new FormAttachment(lastControl, margin);
    fdExecutionInfoLocation.left = new FormAttachment(0, 0); // To the right of the label
    fdExecutionInfoLocation.right = new FormAttachment(100, 0);
    wExecutionInfoLocation.setLayoutData(fdExecutionInfoLocation);
    lastControl = wExecutionInfoLocation;

    wProfile =
        new MetaSelectionLine<>(
            manager.getVariables(),
            manager.getMetadataProvider(),
            ExecutionDataProfile.class,
            wMainComp,
            SWT.LEFT | SWT.BORDER,
            BaseMessages.getString(
                PKG, "PipelineRunConfigurationDialog.label.ExecutionDataProfile"),
            BaseMessages.getString(
                PKG, "PipelineRunConfigurationDialog.toolTip.ExecutionDataProfile"));
    FormData fdProfile = new FormData();
    fdProfile.top = new FormAttachment(lastControl, margin);
    fdProfile.left = new FormAttachment(0, 0); // To the right of the label
    fdProfile.right = new FormAttachment(100, 0);
    wProfile.setLayoutData(fdProfile);
    lastControl = wProfile;

    // Which lineage sink do the runs report their lineage to?
    //
    wLineageSink =
        new MetaSelectionLine<>(
            manager.getVariables(),
            manager.getMetadataProvider(),
            LineageSink.class,
            wMainComp,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER,
            BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.LineageSink"),
            BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.toolTip.LineageSink"));
    FormData fdLineageSink = new FormData();
    fdLineageSink.top = new FormAttachment(lastControl, margin);
    fdLineageSink.left = new FormAttachment(0, 0);
    fdLineageSink.right = new FormAttachment(100, 0);
    wLineageSink.setLayoutData(fdLineageSink);
    lastControl = wLineageSink;

    // What's the type of engine?
    //
    Label wlPluginType = new Label(wMainComp, SWT.RIGHT);
    PropsUi.setLook(wlPluginType);
    wlPluginType.setText(
        BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.label.EngineType"));
    FormData fdlPluginType = new FormData();
    fdlPluginType.top = new FormAttachment(lastControl, margin);
    fdlPluginType.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlPluginType.right = new FormAttachment(middle, -margin);
    wlPluginType.setLayoutData(fdlPluginType);
    wPluginType =
        new ComboVar(manager.getVariables(), wMainComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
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
    wsPluginSpecificComp = new ScrolledComposite(wMainComp, SWT.V_SCROLL | SWT.H_SCROLL);
    wsPluginSpecificComp.setLayout(new FillLayout());
    FormData fdsPluginSpecificComp = new FormData();
    fdsPluginSpecificComp.left = new FormAttachment(0, 0);
    fdsPluginSpecificComp.top = new FormAttachment(lastControl, margin);
    fdsPluginSpecificComp.right = new FormAttachment(100, 0);
    fdsPluginSpecificComp.bottom = new FormAttachment(100, 0);
    wsPluginSpecificComp.setLayoutData(fdsPluginSpecificComp);

    wPluginSpecificComp = new Composite(wsPluginSpecificComp, SWT.BACKGROUND);
    PropsUi.setLook(wPluginSpecificComp);
    FormLayout pluginSpecificLayout = new FormLayout();
    pluginSpecificLayout.marginWidth = PropsUi.getFormMargin();
    pluginSpecificLayout.marginHeight = PropsUi.getFormMargin();
    wPluginSpecificComp.setLayout(pluginSpecificLayout);

    wsPluginSpecificComp.setContent(wPluginSpecificComp);
    wsPluginSpecificComp.setExpandHorizontal(true);
    wsPluginSpecificComp.setExpandVertical(true);

    // Add the plugin specific widgets
    //
    addGuiCompositeWidgets();

    FormData fdMainComp = new FormData();
    fdMainComp.left = new FormAttachment(0, 0);
    fdMainComp.top = new FormAttachment(0, 0);
    fdMainComp.right = new FormAttachment(100, 0);
    fdMainComp.bottom = new FormAttachment(100, 0);
    wMainComp.setLayoutData(fdMainComp);

    wMainComp.pack();
    Rectangle mainBounds = wMainComp.getBounds();

    wMainSComp.setContent(wMainComp);
    wMainSComp.setExpandHorizontal(true);
    wMainSComp.setExpandVertical(true);
    wMainSComp.setMinWidth(mainBounds.width);
    wMainSComp.setMinHeight(mainBounds.height);

    wMainTab.setControl(wMainSComp);

    // Add the variables tab
    //
    CTabItem wVariablesTab = new CTabItem(wTabFolder, SWT.NONE);
    wVariablesTab.setFont(GuiResource.getInstance().getFontDefault());
    wVariablesTab.setText(
        BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.VariablesTab.TabTitle"));
    wVariablesTab.setImage(GuiResource.getInstance().getImageVariable());

    ScrolledComposite wVariablesSComp =
        new ScrolledComposite(wTabFolder, SWT.V_SCROLL | SWT.H_SCROLL);
    wVariablesSComp.setLayout(new FillLayout());

    Composite wVariablesComp = new Composite(wVariablesSComp, SWT.NONE);
    PropsUi.setLook(wVariablesComp);

    FormLayout variablesLayout = new FormLayout();
    variablesLayout.marginWidth = 0;
    variablesLayout.marginHeight = 0;
    wVariablesComp.setLayout(variablesLayout);

    ColumnInfo[] columns =
        createVariablesColumns(
            BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.Variables.Column.Name"),
            BaseMessages.getString(PKG, "PipelineRunConfigurationDialog.Variables.Column.Value"),
            BaseMessages.getString(
                PKG, "PipelineRunConfigurationDialog.Variables.Column.Description"));

    wVariables =
        new TableView(
            manager.getVariables(),
            wVariablesComp,
            SWT.NONE,
            columns,
            workingConfiguration.getConfigurationVariables().size(),
            e -> setChanged(),
            props);
    PropsUi.setLook(wVariables);
    FormData fdVariables = new FormData();
    fdVariables.top = new FormAttachment(0, 0);
    fdVariables.left = new FormAttachment(0, 0);
    fdVariables.bottom = new FormAttachment(100, 0);
    fdVariables.right = new FormAttachment(100, 0);
    wVariables.setLayoutData(fdVariables);

    FormData fdVariablesComp = new FormData();
    fdVariablesComp.left = new FormAttachment(0, 0);
    fdVariablesComp.top = new FormAttachment(0, 0);
    fdVariablesComp.right = new FormAttachment(100, 0);
    fdVariablesComp.bottom = new FormAttachment(100, 0);
    wVariablesComp.setLayoutData(fdVariablesComp);

    wVariablesComp.pack();
    Rectangle variablesBound = wVariablesComp.getBounds();

    wVariablesSComp.setContent(wVariablesComp);
    wVariablesSComp.setExpandHorizontal(true);
    wVariablesSComp.setExpandVertical(true);
    wVariablesSComp.setMinWidth(variablesBound.width);
    wVariablesSComp.setMinHeight(variablesBound.height);

    wVariablesTab.setControl(wVariablesSComp);

    FormData fdTabFolder = new FormData();
    fdTabFolder.left = new FormAttachment(0, 0);
    fdTabFolder.top = new FormAttachment(0, 0);
    fdTabFolder.right = new FormAttachment(100, 0);
    fdTabFolder.bottom = new FormAttachment(100, -margin * 2);
    wTabFolder.setLayoutData(fdTabFolder);

    setWidgetsContent();

    // Some widget set changed
    resetChanged();

    // Add spaces on the tab items, also when the editor is not shown in a dialog
    //
    BaseDialog.addSpacesOnTabs(wTabFolder);

    wTabFolder.setSelection(0);

    // Flush the outgoing view before the user edits the other projection of the working list.
    wTabFolder.addListener(SWT.Selection, e -> flushConfigurationVariables());

    // Add listeners...
    //
    Listener modifyListener = e -> setChanged();
    wName.addListener(SWT.Modify, modifyListener);
    wDescription.addListener(SWT.Modify, modifyListener);
    wDefault.addListener(SWT.Selection, modifyListener);
    wLogDescriptionAtStart.addListener(SWT.Selection, modifyListener);
    wPluginType.addListener(SWT.Modify, modifyListener);
    wPluginType.addListener(SWT.Modify, e -> changeConnectionType());
    wProfile.getComboWidget().addListener(SWT.Modify, modifyListener);
    wProfile.getComboWidget().addListener(SWT.Selection, modifyListener);
    wLineageSink.getComboWidget().addListener(SWT.Modify, modifyListener);
    wLineageSink.getComboWidget().addListener(SWT.Selection, modifyListener);
    wExecutionInfoLocation.getComboWidget().addListener(SWT.Modify, modifyListener);
    wExecutionInfoLocation.getComboWidget().addListener(SWT.Selection, modifyListener);
  }

  private void addGuiCompositeWidgets() {

    // Remove existing children
    //
    for (Control child : wPluginSpecificComp.getChildren()) {
      child.dispose();
    }
    guiCompositeWidgets = null;
    loadBalancingWidgets = null;
    openTelemetryWidgets = null;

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
          PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
          null);
      guiCompositeWidgets.setWidgetsListener(
          new GuiCompositeWidgetsAdapter() {
            @Override
            public void widgetModified(
                GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
              engineWidgetsListener()
                  .ifPresent(
                      listener ->
                          listener.widgetModified(compositeWidgets, changedWidget, widgetId));
              setChanged();
            }
          });
      // Flush form → model before button methods; re-bind model → form after mutations
      // (e.g. Load configuration template). Do not call setWidgetsContent() here: that sets
      // wPluginType and can fire changeConnectionType, which re-reads the still-stale widgets
      // and overwrites the template values just applied to the model.
      guiCompositeWidgets.setCompositeButtonsListener(
          new org.apache.hop.ui.core.gui.IGuiPluginCompositeButtonsListener() {
            @Override
            public void buttonPressed(Object sourceObject) {
              if (sourceObject != null) {
                guiCompositeWidgets.getWidgetsContents(
                    sourceObject, PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
              }
            }

            @Override
            public void afterButtonPressed(Object sourceObject) {
              IPipelineEngineRunConfiguration engine =
                  sourceObject instanceof IPipelineEngineRunConfiguration
                      ? (IPipelineEngineRunConfiguration) sourceObject
                      : workingConfiguration.getEngineRunConfiguration();
              if (engine != null) {
                workingConfiguration.setEngineRunConfiguration(engine);
              }
              if (engine != null
                  && guiCompositeWidgets != null
                  && wPluginSpecificComp != null
                  && !wPluginSpecificComp.isDisposed()) {
                guiCompositeWidgets.setWidgetsContents(
                    engine,
                    wPluginSpecificComp,
                    PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
                adjustEngineWidgets();
                wPluginSpecificComp.layout(true, true);
                updatePluginSpecificMinSize();
              }
              setChanged();
            }
          });
    }
    updatePluginSpecificMinSize();
  }

  /**
   * Lets the engine adjust its own widgets to the values just shown (hide or disable the options
   * that do not apply), through {@link
   * IPipelineEngineRunConfiguration#getGuiWidgetsListenerClassName()}.
   */
  private void adjustEngineWidgets() {
    if (guiCompositeWidgets != null) {
      engineWidgetsListener().ifPresent(listener -> listener.widgetsPopulated(guiCompositeWidgets));
    }
  }

  /**
   * The composite has a single listener slot, which this editor needs for its own change tracking:
   * the engine's listener is forwarded to from there. It belongs to one engine run configuration, a
   * new one is made when the engine type is changed.
   */
  private Optional<IGuiPluginCompositeWidgetsListener> engineWidgetsListener() {
    IPipelineEngineRunConfiguration engine = workingConfiguration.getEngineRunConfiguration();
    if (engine == null) {
      return Optional.empty();
    }
    if (engine != engineListenerConfiguration) {
      engineListenerConfiguration = engine;
      engineListener = createEngineWidgetsListener(engine);
    }
    return Optional.ofNullable(engineListener);
  }

  private IGuiPluginCompositeWidgetsListener createEngineWidgetsListener(
      IPipelineEngineRunConfiguration engine) {
    String className = engine.getGuiWidgetsListenerClassName();
    if (Utils.isEmpty(className)) {
      return null;
    }
    try {
      Class<?> listenerClass = engine.getClass().getClassLoader().loadClass(className);
      return (IGuiPluginCompositeWidgetsListener)
          listenerClass.getConstructor(IPipelineEngineRunConfiguration.class).newInstance(engine);
    } catch (Exception e) {
      HopGui.getInstance()
          .getLog()
          .logError("Error creating the widgets listener " + className + " for the engine", e);
      return null;
    }
  }

  private void updatePluginSpecificMinSize() {
    GuiCompositeWidgets.updateScrolledMinSize(wPluginSpecificComp);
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
      PipelineRunConfiguration.clearDefaultFlagFromOthers(
          manager.getMetadataProvider(), getMetadata().getName());
    }

    super.save();
  }

  @Override
  public void refreshOnDialogActivate() {
    try {
      wExecutionInfoLocation.fillItems();
      wProfile.fillItems();
      wLineageSink.fillItems();
      if (loadBalancingWidgets != null) {
        loadBalancingWidgets.refreshServerNames();
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error refreshing execution metadata lists", e);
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
    if (workingConfiguration.getEngineRunConfiguration() != null) {
      // Only update the engine-type combo when the value actually changes. Unconditional
      // setText fires SWT.Modify → changeConnectionType, which re-reads plugin widgets and
      // can wipe in-memory mutations (e.g. after Load configuration template).
      String pluginName =
          Const.NVL(workingConfiguration.getEngineRunConfiguration().getEnginePluginName(), "");
      if (!pluginName.equals(Const.NVL(wPluginType.getText(), ""))) {
        wPluginType.setText(pluginName);
      }
      if (guiCompositeWidgets != null
          && wPluginSpecificComp != null
          && !wPluginSpecificComp.isDisposed()) {
        guiCompositeWidgets.setWidgetsContents(
            workingConfiguration.getEngineRunConfiguration(),
            wPluginSpecificComp,
            PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
        adjustEngineWidgets();
        updatePluginSpecificMinSize();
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
      if (!wPluginType.getText().isEmpty()) {
        wPluginType.setText("");
      }
    }

    try {
      wProfile.fillItems();
    } catch (Exception e) {
      new ErrorDialog(getShell(), "Error", "Error retrieving execution info profile metadata", e);
    }

    wProfile.setText(Const.NVL(workingConfiguration.getExecutionDataProfileName(), ""));
    try {
      wLineageSink.fillItems();
    } catch (Exception e) {
      new ErrorDialog(getShell(), "Error", "Error getting the list of lineage sinks", e);
    }
    wLineageSink.setText(Const.NVL(workingConfiguration.getLineageSinkName(), ""));

    setVariablesTableContent();
  }

  private void setVariablesTableContent() {
    wVariables.table.removeAll();
    wVariables.table.setItemCount(
        Math.max(1, workingConfiguration.getConfigurationVariables().size()));
    for (int i = 0; i < workingConfiguration.getConfigurationVariables().size(); i++) {
      DescribedVariable vvd = workingConfiguration.getConfigurationVariables().get(i);
      TableItem item = wVariables.table.getItem(i);
      int col = 1;
      item.setText(col++, Const.NVL(vvd.getName(), ""));
      item.setText(col++, Const.NVL(vvd.getValue(), ""));
      item.setText(col++, Const.NVL(vvd.getDescription(), ""));
    }
    wVariables.setRowNums();
    wVariables.optWidth(true);
  }

  @Override
  public void getWidgetsContent(PipelineRunConfiguration meta) {

    meta.setName(wName.getText());
    meta.setDescription(wDescription.getText());
    meta.setDefaultSelection(wDefault.getSelection());
    meta.setLogDescriptionAtStart(wLogDescriptionAtStart.getSelection());
    meta.setExecutionInfoLocationName(wExecutionInfoLocation.getText());

    // Get the plugin specific information from the widgets on the screen
    //
    if (meta.getEngineRunConfiguration() != null
        && guiCompositeWidgets != null
        && !guiCompositeWidgets.getWidgetsMap().isEmpty()) {
      guiCompositeWidgets.getWidgetsContents(
          meta.getEngineRunConfiguration(), PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
    }
    if (loadBalancingWidgets != null
        && meta.getEngineRunConfiguration()
            instanceof ILoadBalancingRunConfiguration loadBalancing) {
      loadBalancingWidgets.getServers(loadBalancing);
    }

    meta.setExecutionDataProfileName(wProfile.getText());
    meta.setLineageSinkName(wLineageSink.getText());

    flushConfigurationVariables();
    if (meta != workingConfiguration) {
      final var copy = new ArrayList<DescribedVariable>();
      for (final var variable : workingConfiguration.getConfigurationVariables()) {
        copy.add(new DescribedVariable(variable));
      }
      meta.setConfigurationVariables(copy);
    }
  }

  private void flushConfigurationVariables() {
    wVariables.closeActiveEditors();
    final var variables = new ArrayList<DescribedVariable>();
    final int count = wVariables.nrNonEmpty();
    for (int i = 0; i < count; i++) {
      final var item = wVariables.getNonEmpty(i);
      final var previous =
          i < workingConfiguration.getConfigurationVariables().size()
              ? workingConfiguration.getConfigurationVariables().get(i)
              : null;
      variables.add(
          new DescribedVariable(
              tableValue(item.getText(1), previous == null ? null : previous.getName()),
              tableValue(item.getText(2), previous == null ? null : previous.getValue()),
              tableValue(item.getText(3), previous == null ? null : previous.getDescription())));
    }
    workingConfiguration.setConfigurationVariables(variables);

    if (openTelemetryWidgets != null) {
      openTelemetryWidgets.apply(variables);
    }
    // Publish the merged list to both views before another extraction or edit. In particular,
    // MetadataEditor.save() extracts again and must not reload the stale pre-projection table.
    setVariablesTableContent();
    if (openTelemetryWidgets != null) {
      openTelemetryWidgets.load(variables);
    }
  }

  private String tableValue(final String text, final String previous) {
    // SWT renders null as empty; reading an untouched cell must not persist that as an edit.
    return text.equals(Const.NVL(previous, "")) ? previous : text;
  }

  private void changeWorkingEngineConfiguration(PipelineRunConfiguration meta) {
    String pluginName = wPluginType.getText();
    IPipelineEngineRunConfiguration engineRunConfiguration = metaMap.get(pluginName);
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
    List<IPlugin> plugins = registry.getPlugins(PipelineEnginePluginType.class);
    String[] types = new String[plugins.size()];
    for (int i = 0; i < types.length; i++) {
      types[i] = plugins.get(i).getName();
    }
    Arrays.sort(types, String.CASE_INSENSITIVE_ORDER);
    return types;
  }

  /**
   * Builds the Variables table columns for a pipeline run configuration. Only the Value column
   * enables the variable picker — names are literal keys and are resolved at runtime only for
   * values (see {@code PipelineEngineFactory.applyVariableDefinitions}).
   */
  static ColumnInfo[] createVariablesColumns(
      String nameTitle, String valueTitle, String descriptionTitle) {
    ColumnInfo[] columns = {
      new ColumnInfo(nameTitle, ColumnInfo.COLUMN_TYPE_TEXT),
      new ColumnInfo(valueTitle, ColumnInfo.COLUMN_TYPE_TEXT),
      new ColumnInfo(descriptionTitle, ColumnInfo.COLUMN_TYPE_TEXT),
    };
    columns[1].setUsingVariables(true);
    return columns;
  }
}
