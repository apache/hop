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

package org.apache.hop.ui.hopgui.file.pipeline.delegates;

import java.util.List;
import java.util.Set;
import org.apache.hop.core.Props;
import org.apache.hop.core.SwtUniversalImage;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.tab.GuiTab;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.datacatalog.PipelineDatasets;
import org.apache.hop.datacatalog.PipelineDatasets.TouchedDataset;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.hopgui.BackgroundThreadFacade;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeColumn;
import org.eclipse.swt.widgets.TreeItem;

/**
 * The Datasets tab of the execution results: the tables and files the transforms of the pipeline
 * declare they read and write, named the way lineage and the data catalogs name them. Nothing runs
 * and no database is asked for anything. Double-clicking a transform selects it on the canvas.
 *
 * <p>The list is only worked out while the tab is shown, and on a background thread: a transform
 * may list files to declare them (Text file input with a wildcard on S3 or SFTP, for example), and
 * doing that on the UI thread would freeze Hop GUI.
 */
@GuiPlugin(description = "Pipeline Graph Datasets Delegate")
public class HopGuiPipelineDatasetsDelegate {
  private static final Class<?> PKG = HopGuiPipelineDatasetsDelegate.class;

  public static final String TAB_ID = "06000-pipeline-datasets-tab";
  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID =
      "HopGuiPipelineDatasetsDelegate-ToolBar";
  private static final String TOOLBAR_ITEM_REFRESH =
      "HopGuiPipelineDatasetsDelegate-Toolbar-10000-Refresh";

  private final HopGuiPipelineGraph pipelineGraph;
  private Tree wTree;

  /** Counts refreshes, on the UI thread, so a slow earlier one cannot overwrite a newer one. */
  private int refreshCount;

  public HopGuiPipelineDatasetsDelegate(HopGui hopGui, HopGuiPipelineGraph pipelineGraph) {
    this.pipelineGraph = pipelineGraph;
  }

  @GuiTab(id = TAB_ID, parentId = HopGuiPipelineGraph.PIPELINE_GRAPH_TABS, description = "Datasets")
  public CTabItem addDatasetsTab(CTabFolder tabFolder) {
    CTabItem tab = new CTabItem(tabFolder, SWT.NONE);
    tab.setFont(GuiResource.getInstance().getFontDefault());
    tab.setImage(GuiResource.getInstance().getImage("ui/images/table.svg"));
    tab.setText(BaseMessages.getString(PKG, "PipelineDatasets.Tab.Name"));

    Composite composite = new Composite(tabFolder, SWT.NONE);
    composite.setLayout(new FormLayout());
    tab.setControl(composite);

    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(composite, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    Control toolbar = toolBarContainer.getControl();
    FormData fdToolBar = new FormData();
    fdToolBar.left = new FormAttachment(0, 0);
    fdToolBar.top = new FormAttachment(0, 0);
    fdToolBar.right = new FormAttachment(100, 0);
    toolbar.setLayoutData(fdToolBar);
    PropsUi.setLook(toolbar, Props.WIDGET_STYLE_TOOLBAR);

    GuiToolbarWidgets toolBarWidgets = new GuiToolbarWidgets();
    toolBarWidgets.registerGuiPluginObject(this);
    toolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_TOOLBAR_PARENT_ID);
    toolbar.pack();

    wTree = new Tree(composite, SWT.V_SCROLL | SWT.H_SCROLL | SWT.FULL_SELECTION);
    wTree.setHeaderVisible(true);
    PropsUi.setLook(wTree);
    TreeColumn datasetColumn = new TreeColumn(wTree, SWT.LEFT);
    datasetColumn.setText(BaseMessages.getString(PKG, "PipelineDatasets.Column.Dataset"));
    datasetColumn.setWidth(400);
    TreeColumn namespaceColumn = new TreeColumn(wTree, SWT.LEFT);
    namespaceColumn.setText(BaseMessages.getString(PKG, "PipelineDatasets.Column.Namespace"));
    namespaceColumn.setWidth(300);

    FormData fdTree = new FormData();
    fdTree.top = new FormAttachment(toolbar, 0);
    fdTree.left = new FormAttachment(0, 0);
    fdTree.right = new FormAttachment(100, 0);
    fdTree.bottom = new FormAttachment(100, 0);
    wTree.setLayoutData(fdTree);
    wTree.addListener(SWT.DefaultSelection, this::selectTransform);

    // The pipeline may have changed since the tab was filled: fill it again when it is shown.
    //
    Listener showListener =
        event -> {
          if (event.item == tab) {
            refresh();
          }
        };
    tabFolder.addListener(SWT.Selection, showListener);
    tab.addListener(SWT.Dispose, event -> tabFolder.removeListener(SWT.Selection, showListener));

    if (tabFolder.getSelection() == tab) {
      refresh();
    }
    return tab;
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_REFRESH,
      toolTip = "i18n::PipelineDatasets.Refresh.Tooltip",
      image = "ui/images/refresh.svg")
  public void refresh() {
    if (wTree == null || wTree.isDisposed()) {
      return;
    }
    PipelineMeta pipelineMeta = pipelineGraph.getPipelineMeta();
    IVariables variables = pipelineGraph.getVariables();
    Display display = wTree.getDisplay();
    int refresh = ++refreshCount;

    showMessage(BaseMessages.getString(PKG, "PipelineDatasets.Loading"));
    BackgroundThreadFacade.start(
        () -> {
          List<TouchedDataset> datasets;
          try {
            datasets = PipelineDatasets.of(pipelineMeta, variables);
          } catch (Exception e) {
            String message = BaseMessages.getString(PKG, "PipelineDatasets.Error", e.getMessage());
            display.asyncExec(
                () -> {
                  if (isCurrent(refresh)) {
                    showMessage(message);
                  }
                });
            return;
          }
          display.asyncExec(
              () -> {
                if (isCurrent(refresh)) {
                  fill(pipelineMeta, datasets);
                }
              });
        },
        "Hop pipeline datasets");
  }

  private boolean isCurrent(int refresh) {
    return refresh == refreshCount && wTree != null && !wTree.isDisposed();
  }

  private void showMessage(String message) {
    wTree.removeAll();
    TreeItem item = new TreeItem(wTree, SWT.NONE);
    item.setText(message);
  }

  private void fill(PipelineMeta pipelineMeta, List<TouchedDataset> datasets) {
    wTree.setRedraw(false);
    wTree.removeAll();
    if (datasets.isEmpty()) {
      TreeItem item = new TreeItem(wTree, SWT.NONE);
      item.setText(BaseMessages.getString(PKG, "PipelineDatasets.NoDatasets"));
    }
    for (TouchedDataset dataset : datasets) {
      TreeItem datasetItem = new TreeItem(wTree, SWT.NONE);
      datasetItem.setText(0, dataset.dataset().name());
      datasetItem.setText(1, dataset.dataset().namespace());
      addTransforms(datasetItem, pipelineMeta, dataset.readBy(), "PipelineDatasets.ReadBy");
      addTransforms(datasetItem, pipelineMeta, dataset.writtenBy(), "PipelineDatasets.WrittenBy");
      datasetItem.setExpanded(true);
    }
    wTree.setRedraw(true);
  }

  private void addTransforms(
      TreeItem datasetItem, PipelineMeta pipelineMeta, Set<String> transformNames, String key) {
    for (String transformName : transformNames) {
      TreeItem item = new TreeItem(datasetItem, SWT.NONE);
      item.setText(0, BaseMessages.getString(PKG, key, transformName));
      item.setData(transformName);
      TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
      if (transformMeta != null) {
        SwtUniversalImage swtImage =
            GuiResource.getInstance().getSwtImageTransform(transformMeta.getPluginId());
        Image image = GuiResource.getInstance().getSmallIcon(swtImage);
        if (image != null) {
          item.setImage(image);
        }
      }
    }
  }

  private void selectTransform(Event event) {
    if (event.item instanceof TreeItem item && item.getData() instanceof String transformName) {
      TransformMeta transformMeta = pipelineGraph.getPipelineMeta().findTransform(transformName);
      if (transformMeta != null) {
        pipelineGraph.unselectAll();
        transformMeta.setSelected(true);
        pipelineGraph.updateGui();
      }
    }
  }
}
