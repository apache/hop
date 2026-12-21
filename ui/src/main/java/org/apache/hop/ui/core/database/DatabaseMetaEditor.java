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

package org.apache.hop.ui.core.database;

import java.sql.Driver;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.DatabaseTestResults;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.SshAuthenticationMethod;
import org.apache.hop.core.database.SshJumpHost;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.database.dialog.DatabaseExplorerDialog;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.HopDescribedVariablesDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.ShowMessageDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.IGuiPluginCompositeWidgetsListener;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.perspective.database.DatabaseWorkbenchViews;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.util.HelpUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.ToolBar;
import org.eclipse.swt.widgets.ToolItem;
import org.jspecify.annotations.Nullable;

@GuiPlugin(description = "This is the editor for database connection metadata")
/**
 * The metadata editor for DatabaseMeta Don't move this class around as it's sync'ed with the
 * DatabaseMeta package to find the dialog.
 */
public class DatabaseMetaEditor extends MetadataEditor<DatabaseMeta> {
  private static final Class<?> PKG = DatabaseMetaEditor.class;
  private static final String CONST_DATABASE_DIALOG_URL_HIDDEN = "DatabaseDialog.Url.Hidden";

  private CTabFolder wTabFolder;

  private Composite wGeneralComp;
  private TextVar wName;
  private Combo wConnectionType;
  private Label wDriverInfo;
  private Button wbDownloadDriver;
  private TextVar wManualUrl;
  private Label wlUsername;
  private TextVar wUsername;
  private Label wlPassword;
  private TextVar wPassword;

  private Composite wDatabaseSpecificComp;
  private GuiCompositeWidgets guiCompositeWidgets;
  private CTabItem jdbcBindingTab;
  private GuiCompositeWidgets jdbcBindingWidgets;
  private IDatabase pluginListenerDatabase;
  private IGuiPluginCompositeWidgetsListener pluginListener;

  private Button wSupportsBoolean;
  private Button wSupportsTimestamp;
  private Button wQuoteAll;
  private Button wForceLowercase;
  private Button wForceUppercase;
  private Button wPreserveCase;
  private TextVar wPreferredSchema;
  private ComboVar wBatchFailureContract;
  private Button wMultiRowDmlDisabled;
  private TextVar wSqlStatements;

  private TableView wOptions;
  private TableView wClientInfo;

  // SSH Tunnel tab widgets
  private Button wSshTunnelEnabled;
  private TextVar wSshTunnelHost;
  private TextVar wSshTunnelPort;
  private TextVar wSshTunnelUsername;
  private TextVar wSshTunnelPassword;
  private Button wSshTunnelUsePrivateKey;
  private TextVar wSshTunnelPrivateKeyFile;
  private TextVar wSshTunnelPassphrase;
  private Label wlSshTunnelPrivateKeyFile;
  private Label wlSshTunnelPassphrase;

  // SSH jump hosts: a list plus the fields of the selected jump host
  private org.eclipse.swt.widgets.List wSshTunnelJumpHostList;
  private Button wSshTunnelJumpHostAdd;
  private Button wSshTunnelJumpHostRemove;
  private Button wSshTunnelJumpHostUp;
  private Button wSshTunnelJumpHostDown;
  private Label wlSshTunnelJumpHostHost;
  private TextVar wSshTunnelJumpHostHost;
  private Label wlSshTunnelJumpHostPort;
  private TextVar wSshTunnelJumpHostPort;
  private Label wlSshTunnelJumpHostUsername;
  private TextVar wSshTunnelJumpHostUsername;
  private Label wlSshTunnelJumpHostAuthentication;
  private Combo wSshTunnelJumpHostAuthentication;
  private Label wlSshTunnelJumpHostPassword;
  private TextVar wSshTunnelJumpHostPassword;
  private Label wlSshTunnelJumpHostPrivateKeyFile;
  private TextVar wSshTunnelJumpHostPrivateKeyFile;
  private Label wlSshTunnelJumpHostPassphrase;
  private TextVar wSshTunnelJumpHostPassphrase;

  /** The editor's own copy of the jump hosts, in order; the fields edit the selected one. */
  private final List<SshJumpHost> sshTunnelJumpHosts = new ArrayList<>();

  /** True while the jump host fields are filled from the list, which is not an edit. */
  private boolean loadingSshTunnelJumpHost;

  private final PropsUi props;
  private int middle;
  private int margin;

  private Map<Class<? extends IDatabase>, IDatabase> metaMap;
  private final List<String> excludedElementIds;

  /**
   * @param hopGui The hop GUI
   * @param manager The metadata
   * @param databaseMeta The object to edit
   */
  public DatabaseMetaEditor(
      HopGui hopGui, MetadataManager<DatabaseMeta> manager, DatabaseMeta databaseMeta) {
    this(hopGui, manager, databaseMeta, databaseMeta.getRemoveItems());
  }

  /**
   * @param hopGui The hop GUI
   * @param manager The metadata
   * @param databaseMeta The object to edit
   * @param excludedElementIds List of GUI element IDs to exclude from the editor
   */
  public DatabaseMetaEditor(
      HopGui hopGui,
      MetadataManager<DatabaseMeta> manager,
      DatabaseMeta databaseMeta,
      List<String> excludedElementIds) {
    super(hopGui, manager, databaseMeta);
    props = PropsUi.getInstance();
    this.excludedElementIds =
        excludedElementIds != null ? excludedElementIds : databaseMeta.getRemoveItems();
    metaMap = populateMetaMap();
    metaMap.put(databaseMeta.getIDatabase().getClass(), databaseMeta.getIDatabase());
  }

  private Map<Class<? extends IDatabase>, IDatabase> populateMetaMap() {
    metaMap = new HashMap<>();
    List<IPlugin> plugins = PluginRegistry.getInstance().getPlugins(DatabasePluginType.class);
    for (IPlugin plugin : plugins) {
      try {
        IDatabase database = (IDatabase) PluginRegistry.getInstance().loadClass(plugin);
        if (database.getDefaultDatabasePort() > 0) {
          database.setPort(Integer.toString(database.getDefaultDatabasePort()));
        }
        database.setPluginId(plugin.getIds()[0]);
        database.setPluginName(plugin.getName());
        database.addDefaultOptions();

        metaMap.put(database.getClass(), database);
      } catch (Exception e) {
        HopGui.getInstance().getLog().logError("Error instantiating database metadata", e);
      }
    }

    return metaMap;
  }

  @Override
  public void createControl(Composite parent) {
    // Create a tabbed interface instead of the confusing left hand side options
    // This will make it more conforming the rest.
    //

    middle = props.getMiddlePct();
    margin = PropsUi.getMargin();

    Label wIcon = new Label(parent, SWT.RIGHT);
    wIcon.setImage(getImage());
    FormData fdlicon = new FormData();
    fdlicon.top = new FormAttachment(0, 0);
    fdlicon.right = new FormAttachment(100, 0);
    wIcon.setLayoutData(fdlicon);
    PropsUi.setLook(wIcon);

    // What's the name - always required, never excluded
    Label wlName = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlName);
    wlName.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionName"));
    FormData fdlName = new FormData();
    fdlName.top = new FormAttachment(0, 0);
    fdlName.left = new FormAttachment(0, 0);
    wlName.setLayoutData(fdlName);

    wName =
        new TextVar(hopGui.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .asNameField(NamingSchemeTypes.HOP_METADATA);
    PropsUi.setLook(wName);
    FormData fdName = new FormData();
    fdName.top = new FormAttachment(wlName, margin);
    fdName.left = new FormAttachment(0, 0);
    fdName.right = new FormAttachment(wIcon, -margin);
    wName.setLayoutData(fdName);

    Label spacer = new Label(parent, SWT.HORIZONTAL | SWT.SEPARATOR);
    FormData fdSpacer = new FormData();
    fdSpacer.left = new FormAttachment(0, 0);
    fdSpacer.top = new FormAttachment(wName, 15);
    fdSpacer.right = new FormAttachment(100, 0);
    spacer.setLayoutData(fdSpacer);

    // Now create the tabs above the buttons...
    wTabFolder = new CTabFolder(parent, SWT.BORDER);
    PropsUi.setLook(wTabFolder, Props.WIDGET_STYLE_TAB);

    addGeneralTab();
    addAdvancedTab();
    wOptions =
        addConnectionPropertiesTab(
            "DatabaseDialog.OptionsTab.title",
            "DatabaseDialog.label.Options",
            "DatabaseDialog.column.Parameter");
    wClientInfo =
        addConnectionPropertiesTab(
            "DatabaseDialog.ClientInfoTab.title",
            "DatabaseDialog.label.ClientInfo",
            "DatabaseDialog.column.ClientInfoName");
    addSshTunnelTab();

    // Add spaces on the tab items, also when the editor is not shown in a dialog
    //
    BaseDialog.addSpacesOnTabs(wTabFolder);

    // Select the general tab
    //
    wTabFolder.setSelection(0);
    FormData fdTabFolder = new FormData();
    fdTabFolder.left = new FormAttachment(0, 0);
    fdTabFolder.top = new FormAttachment(spacer, 15);
    fdTabFolder.right = new FormAttachment(100, 0);
    fdTabFolder.bottom = new FormAttachment(100, -15);
    wTabFolder.setLayoutData(fdTabFolder);

    setWidgetsContent();

    // Some widget set changed
    resetChanged();

    // Add listener to detect change after loading data
    Listener modifyListener =
        event -> {
          setChanged();
          MetadataPerspective.getInstance().updateEditor(this);
        };
    wName.addListener(SWT.Modify, modifyListener);
    wConnectionType.addListener(SWT.Modify, modifyListener);
    wConnectionType.addListener(SWT.Modify, event -> changeConnectionType());
    if (wUsername != null) {
      wUsername.addListener(SWT.Modify, modifyListener);
    }
    if (wPassword != null) {
      wPassword.addListener(SWT.Modify, modifyListener);
    }
    if (wManualUrl != null) {
      wManualUrl.addListener(SWT.Modify, modifyListener);
    }
    wSupportsBoolean.addListener(SWT.Selection, modifyListener);
    wSupportsTimestamp.addListener(SWT.Selection, modifyListener);
    wQuoteAll.addListener(SWT.Selection, modifyListener);
    wForceLowercase.addListener(SWT.Selection, modifyListener);
    wForceUppercase.addListener(SWT.Selection, modifyListener);
    wPreserveCase.addListener(SWT.Selection, modifyListener);
    wPreferredSchema.addListener(SWT.Modify, modifyListener);
    wBatchFailureContract.addListener(SWT.Modify, modifyListener);
    wMultiRowDmlDisabled.addListener(SWT.Selection, modifyListener);
    wSqlStatements.addListener(SWT.Modify, modifyListener);
    wOptions.addListener(SWT.Modify, modifyListener);
    wClientInfo.addListener(SWT.Modify, modifyListener);
    wSshTunnelEnabled.addListener(SWT.Selection, modifyListener);
    wSshTunnelEnabled.addListener(SWT.Selection, event -> enableSshTunnelFields());
    wSshTunnelHost.addListener(SWT.Modify, modifyListener);
    wSshTunnelPort.addListener(SWT.Modify, modifyListener);
    wSshTunnelUsername.addListener(SWT.Modify, modifyListener);
    wSshTunnelPassword.addListener(SWT.Modify, modifyListener);
    wSshTunnelUsePrivateKey.addListener(SWT.Selection, modifyListener);
    wSshTunnelUsePrivateKey.addListener(SWT.Selection, event -> enableSshTunnelFields());
    wSshTunnelPrivateKeyFile.addListener(SWT.Modify, modifyListener);
    wSshTunnelPassphrase.addListener(SWT.Modify, modifyListener);

    // Showing another jump host fills the fields: only a real edit changes the connection
    Listener jumpHostFieldListener =
        event -> {
          if (storeSelectedSshTunnelJumpHost()) {
            modifyListener.handleEvent(event);
          }
        };
    wSshTunnelJumpHostHost.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostPort.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostUsername.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostAuthentication.addListener(SWT.Selection, jumpHostFieldListener);
    wSshTunnelJumpHostPassword.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostPrivateKeyFile.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostPassphrase.addListener(SWT.Modify, jumpHostFieldListener);
    wSshTunnelJumpHostList.addListener(SWT.Selection, event -> loadSelectedSshTunnelJumpHost());
    wSshTunnelJumpHostAdd.addListener(
        SWT.Selection,
        event -> {
          addSshTunnelJumpHost();
          modifyListener.handleEvent(event);
        });
    wSshTunnelJumpHostRemove.addListener(
        SWT.Selection,
        event -> {
          if (removeSshTunnelJumpHost()) {
            modifyListener.handleEvent(event);
          }
        });
    wSshTunnelJumpHostUp.addListener(
        SWT.Selection,
        event -> {
          if (moveSshTunnelJumpHost(-1)) {
            modifyListener.handleEvent(event);
          }
        });
    wSshTunnelJumpHostDown.addListener(
        SWT.Selection,
        event -> {
          if (moveSshTunnelJumpHost(1)) {
            modifyListener.handleEvent(event);
          }
        });
  }

  private void addGeneralTab() {

    CTabItem wGeneralTab = new CTabItem(wTabFolder, SWT.NONE);
    wGeneralTab.setFont(GuiResource.getInstance().getFontDefault());
    wGeneralTab.setText(BaseMessages.getString(PKG, "DatabaseDialog.DbTab.title"));

    wGeneralComp = new Composite(wTabFolder, SWT.NONE);
    PropsUi.setLook(wGeneralComp);

    FormLayout genLayout = new FormLayout();
    genLayout.marginWidth = PropsUi.getFormMargin() * 2;
    genLayout.marginHeight = PropsUi.getFormMargin() * 2;
    wGeneralComp.setLayout(genLayout);

    // What's the type of database access?
    //
    Label wlConnectionType = new Label(wGeneralComp, SWT.RIGHT);
    PropsUi.setLook(wlConnectionType);
    wlConnectionType.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionType"));
    FormData fdlConnectionType = new FormData();
    fdlConnectionType.top = new FormAttachment(0, margin);
    fdlConnectionType.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlConnectionType.right = new FormAttachment(middle, -margin);
    wlConnectionType.setLayoutData(fdlConnectionType);

    ToolBar wToolBar = new ToolBar(wGeneralComp, SWT.FLAT | SWT.HORIZONTAL);
    FormData fdToolBar = new FormData();
    fdToolBar.right = new FormAttachment(100, 0);
    fdToolBar.top = new FormAttachment(0, 0);
    wToolBar.setLayoutData(fdToolBar);
    PropsUi.setLook(wToolBar, Props.WIDGET_STYLE_DEFAULT);

    ToolItem item = new ToolItem(wToolBar, SWT.PUSH);
    item.setImage(GuiResource.getInstance().getImageHelp());
    item.setToolTipText(BaseMessages.getString(PKG, "System.Tooltip.Help"));
    item.addListener(SWT.Selection, e -> onHelpDatabaseType());

    wConnectionType = new Combo(wGeneralComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.READ_ONLY);
    wConnectionType.setItems(getConnectionTypes());
    PropsUi.setLook(wConnectionType);
    FormData fdConnectionType = new FormData();
    fdConnectionType.top = new FormAttachment(wlConnectionType, 0, SWT.CENTER);
    fdConnectionType.left = new FormAttachment(middle, 0); // To the right of the label
    fdConnectionType.right = new FormAttachment(wToolBar, -margin);
    wConnectionType.setLayoutData(fdConnectionType);
    Control lastControl = wConnectionType;

    // JDBC Driver information
    //
    Label wlDriverInfo = new Label(wGeneralComp, SWT.RIGHT);
    PropsUi.setLook(wlDriverInfo);
    wlDriverInfo.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.InstalledDriver"));
    FormData fdlDriverInfo = new FormData();
    fdlDriverInfo.top = new FormAttachment(lastControl, margin * 2);
    fdlDriverInfo.left = new FormAttachment(0, 0);
    fdlDriverInfo.right = new FormAttachment(middle, -margin);
    wlDriverInfo.setLayoutData(fdlDriverInfo);

    // "Download driver" button - shown only when the selected database type has a downloadable
    // driver in the catalog that isn't installed yet (toggled in updateDriverInfo()).
    wbDownloadDriver = new Button(wGeneralComp, SWT.PUSH);
    PropsUi.setLook(wbDownloadDriver);
    wbDownloadDriver.setText(BaseMessages.getString(PKG, "DatabaseDialog.button.DownloadDriver"));
    FormData fdDownloadDriver = new FormData();
    fdDownloadDriver.top = new FormAttachment(wlDriverInfo, 0, SWT.CENTER);
    fdDownloadDriver.right = new FormAttachment(100, 0);
    wbDownloadDriver.setLayoutData(fdDownloadDriver);
    wbDownloadDriver.addListener(SWT.Selection, e -> downloadDriver());
    wbDownloadDriver.setVisible(false);

    wDriverInfo = new Label(wGeneralComp, SWT.LEFT);
    wDriverInfo.setEnabled(false);
    PropsUi.setLook(wDriverInfo);
    FormData fdDriverInfo = new FormData();
    fdDriverInfo.top = new FormAttachment(wlDriverInfo, 0, SWT.CENTER);
    fdDriverInfo.left = new FormAttachment(middle, 0);
    fdDriverInfo.right = new FormAttachment(wbDownloadDriver, -margin);
    wDriverInfo.setLayoutData(fdDriverInfo);
    lastControl = wbDownloadDriver;

    // Username field - only create if not excluded
    //
    if (!excludedElementIds.contains(BaseDatabaseMeta.ELEMENT_ID_USERNAME)) {
      wlUsername = new Label(wGeneralComp, SWT.RIGHT);
      PropsUi.setLook(wlUsername);
      wlUsername.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.Username"));
      FormData fdlUsername = new FormData();
      fdlUsername.top = new FormAttachment(lastControl, margin * 2); // At the bottom of this tab
      fdlUsername.left = new FormAttachment(0, 0); // First one in the left top corner
      fdlUsername.right = new FormAttachment(middle, -margin);
      wlUsername.setLayoutData(fdlUsername);
      wUsername =
          new TextVar(manager.getVariables(), wGeneralComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
      PropsUi.setLook(wUsername);
      FormData fdUsername = new FormData();
      fdUsername.top = new FormAttachment(wlUsername, 0, SWT.CENTER);
      fdUsername.left = new FormAttachment(middle, 0); // To the right of the label
      fdUsername.right = new FormAttachment(100, 0);
      wUsername.setLayoutData(fdUsername);
      lastControl = wUsername;
    }

    // Password field - only create if not excluded
    //
    if (!excludedElementIds.contains(BaseDatabaseMeta.ELEMENT_ID_PASSWORD)) {
      wlPassword = new Label(wGeneralComp, SWT.RIGHT);
      PropsUi.setLook(wlPassword);
      wlPassword.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.Password"));
      FormData fdlPassword = new FormData();
      fdlPassword.top = new FormAttachment(lastControl, margin * 2); // At the bottom of this tab
      fdlPassword.left = new FormAttachment(0, 0); // First one in the left top corner
      fdlPassword.right = new FormAttachment(middle, -margin);
      wlPassword.setLayoutData(fdlPassword);
      wPassword =
          new TextVar(
              manager.getVariables(),
              wGeneralComp,
              SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.PASSWORD);
      PropsUi.setLook(wPassword);
      FormData fdPassword = new FormData();
      fdPassword.top = new FormAttachment(wlPassword, 0, SWT.CENTER);
      fdPassword.left = new FormAttachment(middle, 0); // To the right of the label
      fdPassword.right = new FormAttachment(100, 0);
      wPassword.setLayoutData(fdPassword);
      lastControl = wPassword;
    }

    // Add a composite area
    //
    wDatabaseSpecificComp = new Composite(wGeneralComp, SWT.BACKGROUND);
    wDatabaseSpecificComp.setLayout(new FormLayout());
    FormData fdDatabaseSpecificComp = new FormData();
    fdDatabaseSpecificComp.left = new FormAttachment(0, 0);
    fdDatabaseSpecificComp.right = new FormAttachment(100, 0);
    fdDatabaseSpecificComp.top = new FormAttachment(lastControl, margin);
    wDatabaseSpecificComp.setLayoutData(fdDatabaseSpecificComp);
    PropsUi.setLook(wDatabaseSpecificComp);
    lastControl = wDatabaseSpecificComp;

    // Now add the database plugin specific widgets
    //
    guiCompositeWidgets = new GuiCompositeWidgets(manager.getVariables());
    guiCompositeWidgets.createCompositeWidgets(
        getMetadata().getIDatabase(),
        null,
        wDatabaseSpecificComp,
        DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
        null);

    // Add listener to detect change
    guiCompositeWidgets.setWidgetsListener(createWidgetsListener());

    addCompositeWidgetsUsernamePassword();
    addDefaultPortButton();

    // manual URL field - only create if not excluded
    //
    if (!excludedElementIds.contains(BaseDatabaseMeta.ELEMENT_ID_MANUAL_URL)) {
      Label wlManualUrl = new Label(wGeneralComp, SWT.RIGHT);
      PropsUi.setLook(wlManualUrl);
      wlManualUrl.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.ManualUrl"));
      FormData fdlManualUrl = new FormData();
      fdlManualUrl.top = new FormAttachment(lastControl, margin * 2); // At the bottom of this tab
      fdlManualUrl.left = new FormAttachment(0, 0); // First one in the left top corner
      fdlManualUrl.right = new FormAttachment(middle, -margin);
      wlManualUrl.setLayoutData(fdlManualUrl);
      wManualUrl =
          new TextVar(manager.getVariables(), wGeneralComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
      PropsUi.setLook(wManualUrl);
      FormData fdManualUrl = new FormData();
      fdManualUrl.top = new FormAttachment(wlManualUrl, 0, SWT.CENTER);
      fdManualUrl.left = new FormAttachment(middle, 0); // To the right of the label
      fdManualUrl.right = new FormAttachment(100, 0);
      wManualUrl.setLayoutData(fdManualUrl);
      wManualUrl.addListener(SWT.Modify, e -> enableFields());
    }

    FormData fdGeneralComp = new FormData();
    fdGeneralComp.left = new FormAttachment(0, 0);
    fdGeneralComp.top = new FormAttachment(0, 0);
    fdGeneralComp.right = new FormAttachment(100, 0);
    fdGeneralComp.bottom = new FormAttachment(100, 0);
    wGeneralComp.setLayoutData(fdGeneralComp);

    wGeneralComp.layout();
    wGeneralTab.setControl(wGeneralComp);
  }

  /**
   * The composite has a single listener slot, which this editor needs for its own change tracking.
   * Database plugins that adjust their own widgets -- to enable, hide or otherwise change them --
   * through {@link IDatabase#getGuiWidgetsListenerClassName()}, or by implementing {@link
   * IGuiPluginCompositeWidgetsListener} themselves, are forwarded to from here; without this their
   * callbacks would never fire.
   */
  private IGuiPluginCompositeWidgetsListener createWidgetsListener() {
    return new GuiCompositeWidgetsAdapter() {
      @Override
      public void widgetsCreated(GuiCompositeWidgets compositeWidgets) {
        pluginWidgetsListener().ifPresent(listener -> listener.widgetsCreated(compositeWidgets));
      }

      @Override
      public void widgetsPopulated(GuiCompositeWidgets compositeWidgets) {
        pluginWidgetsListener().ifPresent(listener -> listener.widgetsPopulated(compositeWidgets));
      }

      @Override
      public void widgetModified(
          GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
        setChanged();
        updateDriverInfo();
        pluginWidgetsListener()
            .ifPresent(
                listener -> listener.widgetModified(compositeWidgets, changedWidget, widgetId));
      }

      @Override
      public void persistContents(GuiCompositeWidgets compositeWidgets) {
        pluginWidgetsListener().ifPresent(listener -> listener.persistContents(compositeWidgets));
      }
    };
  }

  private Optional<IGuiPluginCompositeWidgetsListener> pluginWidgetsListener() {
    DatabaseMeta databaseMeta = getMetadata();
    if (databaseMeta == null) {
      return Optional.empty();
    }
    IDatabase iDatabase = databaseMeta.getIDatabase();
    if (iDatabase instanceof IGuiPluginCompositeWidgetsListener listener) {
      return Optional.of(listener);
    }
    // The listener belongs to one database object: make a new one when the type is changed.
    if (iDatabase != pluginListenerDatabase) {
      pluginListenerDatabase = iDatabase;
      pluginListener = createPluginWidgetsListener(iDatabase);
    }
    return Optional.ofNullable(pluginListener);
  }

  private IGuiPluginCompositeWidgetsListener createPluginWidgetsListener(IDatabase iDatabase) {
    String className = iDatabase == null ? null : iDatabase.getGuiWidgetsListenerClassName();
    if (Utils.isEmpty(className)) {
      return null;
    }
    try {
      Class<?> listenerClass = iDatabase.getClass().getClassLoader().loadClass(className);
      return (IGuiPluginCompositeWidgetsListener)
          listenerClass.getConstructor(IDatabase.class).newInstance(iDatabase);
    } catch (Exception e) {
      HopGui.getInstance()
          .getLog()
          .logError("Error creating the widgets listener " + className + " for the database", e);
      return null;
    }
  }

  private void addDefaultPortButton() {
    Control portControl = guiCompositeWidgets.getWidgetsMap().get(BaseDatabaseMeta.ELEMENT_ID_PORT);
    if (portControl == null
        || portControl.isDisposed()
        || !(portControl.getLayoutData() instanceof FormData fdPort)
        || getMetadata().getIDatabase().getDefaultDatabasePort() <= 0) {
      return;
    }

    Button wbDefaultPort = new Button(portControl.getParent(), SWT.PUSH);
    wbDefaultPort.setText(BaseMessages.getString(PKG, "DatabaseDialog.button.DefaultPort"));
    PropsUi.setLook(wbDefaultPort);
    FormData fdDefaultPort = new FormData();
    fdDefaultPort.right = new FormAttachment(100, 0);
    fdDefaultPort.top = new FormAttachment(portControl, 0, SWT.CENTER);
    wbDefaultPort.setLayoutData(fdDefaultPort);
    fdPort.right = new FormAttachment(wbDefaultPort, -PropsUi.getMargin());

    // The action widget of the port row, so that hiding or collapsing the row takes it along
    guiCompositeWidgets.getActionWidgetsMap().put(BaseDatabaseMeta.ELEMENT_ID_PORT, wbDefaultPort);

    wbDefaultPort.addListener(SWT.Selection, event -> setDefaultPort());
  }

  private void setDefaultPort() {
    int defaultPort = getMetadata().getIDatabase().getDefaultDatabasePort();
    Control portControl = guiCompositeWidgets.getWidgetsMap().get(BaseDatabaseMeta.ELEMENT_ID_PORT);
    if (defaultPort <= 0 || portControl == null || portControl.isDisposed()) {
      return;
    }
    if (portControl instanceof TextVar portVar) {
      portVar.setText(Integer.toString(defaultPort));
    }
  }

  private void addCompositeWidgetsUsernamePassword() {
    // Add username and password to the mix so folks can enable/disable those
    //
    if (wlUsername != null) {
      guiCompositeWidgets.getWidgetsMap().put(BaseDatabaseMeta.ID_USERNAME_LABEL, wlUsername);
    }
    if (wUsername != null) {
      guiCompositeWidgets.getWidgetsMap().put(BaseDatabaseMeta.ID_USERNAME_WIDGET, wUsername);
    }
    if (wlPassword != null) {
      guiCompositeWidgets.getWidgetsMap().put(BaseDatabaseMeta.ID_PASSWORD_LABEL, wlPassword);
    }
    if (wPassword != null) {
      guiCompositeWidgets.getWidgetsMap().put(BaseDatabaseMeta.ID_PASSWORD_WIDGET, wPassword);
    }
  }

  private final AtomicBoolean busyChangingConnectionType = new AtomicBoolean(false);

  private void changeConnectionType() {

    if (busyChangingConnectionType.get()) {
      return;
    }
    busyChangingConnectionType.set(true);

    DatabaseMeta databaseMeta = this.getMetadata();

    String newTypeName = wConnectionType.getText();
    String oldTypeName = databaseMeta.getPluginName();
    if (Utils.isEmpty(newTypeName) || newTypeName.equalsIgnoreCase(oldTypeName)) {
      busyChangingConnectionType.set(false);
      return;
    }

    // Keep track of the old database type since this changes when getting the content
    //
    Class<? extends IDatabase> oldClass = databaseMeta.getIDatabase().getClass();
    wConnectionType.setText(Const.NVL(oldTypeName, newTypeName));

    // Capture any information on the widgets
    //
    this.getWidgetsContent(databaseMeta);

    // Save the state of this type, so we can switch back and forth
    //
    IDatabase oldDatabase = databaseMeta.getIDatabase();
    metaMap.put(oldClass, oldDatabase);

    // Now change the data type
    //
    wConnectionType.setText(newTypeName);
    databaseMeta.setDatabaseType(newTypeName);

    // Get possible information from the metadata map (from previous work)
    //
    IDatabase enteredDatabase = databaseMeta.getIDatabase();
    IDatabase savedDatabase = metaMap.get(enteredDatabase.getClass());
    if (savedDatabase != null) {
      databaseMeta.setIDatabase(savedDatabase);
      copyEnteredFields(enteredDatabase, savedDatabase);
    }
    copyClientInfoAttributes(oldDatabase, databaseMeta.getIDatabase());

    // Remove existing children
    //
    for (Control child : wDatabaseSpecificComp.getChildren()) {
      child.dispose();
    }

    // Re-add the widgets
    //
    guiCompositeWidgets = new GuiCompositeWidgets(manager.getVariables());
    guiCompositeWidgets.createCompositeWidgets(
        databaseMeta.getIDatabase(),
        null,
        wDatabaseSpecificComp,
        DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
        null);
    guiCompositeWidgets.setWidgetsListener(createWidgetsListener());
    addCompositeWidgetsUsernamePassword();
    addDefaultPortButton();
    if (savedDatabase != null) {
      copyEnteredPort(enteredDatabase, savedDatabase);
    }

    // Put the data back
    //
    setWidgetsContent();

    wGeneralComp.layout(true, true);

    busyChangingConnectionType.set(false);
  }

  private void copyEnteredFields(IDatabase entered, IDatabase target) {
    target.setAccessType(entered.getAccessType());
    target.setHostname(entered.getHostname());
    target.setDatabaseName(entered.getDatabaseName());
    target.setUsername(entered.getUsername());
    target.setPassword(entered.getPassword());
    target.setServername(entered.getServername());
    target.setDataTablespace(entered.getDataTablespace());
    target.setIndexTablespace(entered.getIndexTablespace());
    if (target instanceof BaseDatabaseMeta database) {
      database.setCachePreparedStatementParameterTypes(
          entered.isCachePreparedStatementParameterTypes());
    }
  }

  // Only a type that shows the port field can take the entered port: the ones that hide it build
  // their URL from the default and leave no way to correct a copied value. An empty port falls
  // back to the new default rather than to the cached one, which the user may have cleared.
  private void copyEnteredPort(IDatabase entered, IDatabase target) {
    Control portControl = guiCompositeWidgets.getWidgetsMap().get(BaseDatabaseMeta.ELEMENT_ID_PORT);
    if (portControl != null && StringUtils.isNotEmpty(entered.getPort())) {
      target.setPort(entered.getPort());
    } else if (target.getDefaultDatabasePort() > 0) {
      target.setPort(Integer.toString(target.getDefaultDatabasePort()));
    } else {
      target.setPort("");
    }
  }

  @Getter
  @Setter
  @GuiPlugin(id = "GUI-JdbcBindingOptions")
  public static final class JdbcBindingOptions {
    private static final String GUI_JDBC_BINDING_PARENT_ID = "DatabaseMeta-JdbcBinding";

    @GuiWidgetElement(
        id = "cachePreparedStatementParameterTypes",
        order = "01",
        label = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.label.CacheParameterTypes",
        toolTip = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.tooltip.CacheParameterTypes",
        type = GuiElementType.CHECKBOX,
        parentId = GUI_JDBC_BINDING_PARENT_ID,
        groupType = GuiWidgetGroupType.BOXES,
        group = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.group.ParameterTypes")
    private boolean cachePreparedStatementParameterTypes = true;
  }

  private void updateJdbcBindingTab(final BaseDatabaseMeta options) {
    if (options == null) {
      if (jdbcBindingTab != null) {
        jdbcBindingTab.getControl().dispose();
        jdbcBindingTab.dispose();
        jdbcBindingTab = null;
        jdbcBindingWidgets = null;
      }
      return;
    }
    final var widgetsData = new JdbcBindingOptions();
    widgetsData.setCachePreparedStatementParameterTypes(
        options.isCachePreparedStatementParameterTypes());
    if (jdbcBindingTab == null) {
      addJdbcBindingTab(widgetsData);
    }
    jdbcBindingWidgets.setWidgetsContents(
        widgetsData, null, JdbcBindingOptions.GUI_JDBC_BINDING_PARENT_ID);
  }

  private void addJdbcBindingTab(final JdbcBindingOptions options) {
    // Insert after General and Advanced, also when switching from a dialect without this option.
    jdbcBindingTab = new CTabItem(wTabFolder, SWT.NONE, 2);
    jdbcBindingTab.setFont(GuiResource.getInstance().getFontDefault());
    jdbcBindingTab.setText(BaseMessages.getString(PKG, "DatabaseDialog.JdbcBindingTab.title"));

    final var composite = new Composite(wTabFolder, SWT.NONE);
    PropsUi.setLook(composite);
    composite.setLayout(new FormLayout());
    jdbcBindingWidgets =
        GuiCompositeWidgets.addScrolledComposite(
            composite,
            manager.getVariables(),
            null,
            null,
            JdbcBindingOptions.GUI_JDBC_BINDING_PARENT_ID,
            options);
    jdbcBindingWidgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets widgets, Control changedWidget, String widgetId) {
            setChanged();
          }
        });
    jdbcBindingTab.setControl(composite);
    BaseDialog.addSpacesOnTabs(wTabFolder);
  }

  private void addAdvancedTab() {

    CTabItem wAdvancedTab = new CTabItem(wTabFolder, SWT.NONE);
    wAdvancedTab.setFont(GuiResource.getInstance().getFontDefault());
    wAdvancedTab.setText(BaseMessages.getString(PKG, "DatabaseDialog.AdvancedTab.title"));

    Composite wAdvancedComp = new Composite(wTabFolder, SWT.NONE);
    PropsUi.setLook(wAdvancedComp);

    FormLayout advancedLayout = new FormLayout();
    advancedLayout.marginWidth = PropsUi.getFormMargin() * 2;
    advancedLayout.marginHeight = PropsUi.getFormMargin() * 2;
    wAdvancedComp.setLayout(advancedLayout);

    // Supports the Boolean data type?
    //
    Label wlSupportsBoolean = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlSupportsBoolean);
    wlSupportsBoolean.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionSupportsBoolean"));
    FormData fdlSupportsBoolean = new FormData();
    fdlSupportsBoolean.top = new FormAttachment(0, 0);
    fdlSupportsBoolean.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlSupportsBoolean.right = new FormAttachment(middle, 0);
    wlSupportsBoolean.setLayoutData(fdlSupportsBoolean);
    wSupportsBoolean = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wSupportsBoolean);
    FormData fdSupportsBoolean = new FormData();
    fdSupportsBoolean.top = new FormAttachment(wlSupportsBoolean, 0, SWT.CENTER);
    fdSupportsBoolean.left = new FormAttachment(middle, margin); // To the right of the label
    fdSupportsBoolean.right = new FormAttachment(100, 0);
    wSupportsBoolean.setLayoutData(fdSupportsBoolean);
    Control lastControl = wSupportsBoolean;

    // Supports the Timestamp data type?
    //
    Label wlSupportsTimestamp = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlSupportsTimestamp);
    wlSupportsTimestamp.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionSupportsTimestamp"));
    FormData fdlSupportsTimestamp = new FormData();
    fdlSupportsTimestamp.top = new FormAttachment(lastControl, margin);
    fdlSupportsTimestamp.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlSupportsTimestamp.right = new FormAttachment(middle, 0);
    wlSupportsTimestamp.setLayoutData(fdlSupportsTimestamp);
    wSupportsTimestamp = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wSupportsTimestamp);
    FormData fdSupportsTimestamp = new FormData();
    fdSupportsTimestamp.top = new FormAttachment(wlSupportsTimestamp, 0, SWT.CENTER);
    fdSupportsTimestamp.left = new FormAttachment(middle, margin); // To the right of the label
    fdSupportsTimestamp.right = new FormAttachment(100, 0);
    wSupportsTimestamp.setLayoutData(fdSupportsTimestamp);
    lastControl = wSupportsTimestamp;

    // Quote all in database?
    //
    Label wlQuoteAll = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlQuoteAll);
    wlQuoteAll.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.AdvancedQuoteAllFields"));
    FormData fdlQuoteAll = new FormData();
    fdlQuoteAll.top = new FormAttachment(lastControl, margin);
    fdlQuoteAll.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlQuoteAll.right = new FormAttachment(middle, 0);
    wlQuoteAll.setLayoutData(fdlQuoteAll);
    wQuoteAll = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wQuoteAll);
    FormData fdQuoteAll = new FormData();
    fdQuoteAll.top = new FormAttachment(wlQuoteAll, 0, SWT.CENTER);
    fdQuoteAll.left = new FormAttachment(middle, margin); // To the right of the label
    fdQuoteAll.right = new FormAttachment(100, 0);
    wQuoteAll.setLayoutData(fdQuoteAll);
    lastControl = wQuoteAll;

    // Force all identifiers to lowercase?
    //
    Label wlForceLowercase = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlForceLowercase);
    wlForceLowercase.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.AdvancedForceIdentifiersLowerCase"));
    FormData fdlForceLowercase = new FormData();
    fdlForceLowercase.top = new FormAttachment(lastControl, margin);
    fdlForceLowercase.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlForceLowercase.right = new FormAttachment(middle, 0);
    wlForceLowercase.setLayoutData(fdlForceLowercase);
    wForceLowercase = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wForceLowercase);
    FormData fdForceLowercase = new FormData();
    fdForceLowercase.top = new FormAttachment(wlForceLowercase, 0, SWT.CENTER);
    fdForceLowercase.left = new FormAttachment(middle, margin); // To the right of the label
    fdForceLowercase.right = new FormAttachment(100, 0);
    wForceLowercase.setLayoutData(fdForceLowercase);
    lastControl = wForceLowercase;

    // Force all identifiers to uppercase?
    //
    Label wlForceUppercase = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlForceUppercase);
    wlForceUppercase.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.AdvancedForceIdentifiersUpperCase"));
    FormData fdlForceUppercase = new FormData();
    fdlForceUppercase.top = new FormAttachment(lastControl, margin);
    fdlForceUppercase.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlForceUppercase.right = new FormAttachment(middle, 0);
    wlForceUppercase.setLayoutData(fdlForceUppercase);
    wForceUppercase = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wForceUppercase);
    FormData fdForceUppercase = new FormData();
    fdForceUppercase.top = new FormAttachment(wlForceUppercase, 0, SWT.CENTER);
    fdForceUppercase.left = new FormAttachment(middle, margin); // To the right of the label
    fdForceUppercase.right = new FormAttachment(100, 0);
    wForceUppercase.setLayoutData(fdForceUppercase);
    lastControl = wForceUppercase;

    // Preserve case of reserved keywords?
    //
    Label wlPreserveCase = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlPreserveCase);
    wlPreserveCase.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionPreserveCase"));
    FormData fdlPreserveCase = new FormData();
    fdlPreserveCase.top = new FormAttachment(lastControl, margin);
    fdlPreserveCase.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlPreserveCase.right = new FormAttachment(middle, 0);
    wlPreserveCase.setLayoutData(fdlPreserveCase);
    wPreserveCase = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wPreserveCase);
    FormData fdPreserveCase = new FormData();
    fdPreserveCase.top = new FormAttachment(wlPreserveCase, 0, SWT.CENTER);
    fdPreserveCase.left = new FormAttachment(middle, margin); // To the right of the label
    fdPreserveCase.right = new FormAttachment(100, 0);
    wPreserveCase.setLayoutData(fdPreserveCase);
    lastControl = wPreserveCase;

    // The preferred schema to use
    //
    Label wlPreferredSchema = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlPreferredSchema);
    wlPreferredSchema.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.PreferredSchemaName"));
    FormData fdlPreferredSchema = new FormData();
    fdlPreferredSchema.top = new FormAttachment(lastControl, margin);
    fdlPreferredSchema.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlPreferredSchema.right = new FormAttachment(middle, 0);
    wlPreferredSchema.setLayoutData(fdlPreferredSchema);
    wPreferredSchema =
        new TextVar(manager.getVariables(), wAdvancedComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wPreferredSchema);
    FormData fdPreferredSchema = new FormData();
    fdPreferredSchema.top = new FormAttachment(wlPreferredSchema, 0, SWT.CENTER);
    fdPreferredSchema.left = new FormAttachment(middle, margin); // To the right of the label
    fdPreferredSchema.right = new FormAttachment(100, 0);
    wPreferredSchema.setLayoutData(fdPreferredSchema);
    lastControl = wPreferredSchema;

    // What the driver does with a failed batch, when the connection options change it
    //
    Label wlBatchFailureContract = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlBatchFailureContract);
    wlBatchFailureContract.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.BatchFailureContract"));
    wlBatchFailureContract.setToolTipText(
        BaseMessages.getString(PKG, "DatabaseDialog.tooltip.BatchFailureContract"));
    FormData fdlBatchFailureContract = new FormData();
    fdlBatchFailureContract.top = new FormAttachment(lastControl, margin);
    fdlBatchFailureContract.left = new FormAttachment(0, 0);
    fdlBatchFailureContract.right = new FormAttachment(middle, 0);
    wlBatchFailureContract.setLayoutData(fdlBatchFailureContract);
    wBatchFailureContract =
        new ComboVar(manager.getVariables(), wAdvancedComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wBatchFailureContract);
    wBatchFailureContract.setToolTipText(
        BaseMessages.getString(PKG, "DatabaseDialog.tooltip.BatchFailureContract"));
    // The dialect's own setting first, then "as before" (UNKNOWN) and the contracts a connection
    // option can call for. NO_BATCH_SUPPORT is the dialect's to say, not a connection's.
    List<String> items = new ArrayList<>();
    items.add(BaseMessages.getString(PKG, "DatabaseDialog.BatchFailureContract.Automatic"));
    for (BatchFailureContract value :
        new BatchFailureContract[] {
          BatchFailureContract.UNKNOWN,
          BatchFailureContract.MARKS_FAILED_ROWS,
          BatchFailureContract.KEEPS_PREFIX,
          BatchFailureContract.LOSES_WHOLE_BATCH
        }) {
      items.add(value.getDescription());
    }
    wBatchFailureContract.setItems(items.toArray(new String[0]));
    FormData fdBatchFailureContract = new FormData();
    fdBatchFailureContract.top = new FormAttachment(wlBatchFailureContract, 0, SWT.CENTER);
    fdBatchFailureContract.left = new FormAttachment(middle, margin);
    fdBatchFailureContract.right = new FormAttachment(100, 0);
    wBatchFailureContract.setLayoutData(fdBatchFailureContract);
    lastControl = wBatchFailureContract;

    // One row per statement, whatever rows per statement a transform asks for
    //
    Label wlMultiRowDmlDisabled = new Label(wAdvancedComp, SWT.RIGHT);
    PropsUi.setLook(wlMultiRowDmlDisabled);
    wlMultiRowDmlDisabled.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.MultiRowDmlDisabled"));
    wlMultiRowDmlDisabled.setToolTipText(
        BaseMessages.getString(PKG, "DatabaseDialog.tooltip.MultiRowDmlDisabled"));
    FormData fdlMultiRowDmlDisabled = new FormData();
    fdlMultiRowDmlDisabled.top = new FormAttachment(lastControl, margin);
    fdlMultiRowDmlDisabled.left = new FormAttachment(0, 0);
    fdlMultiRowDmlDisabled.right = new FormAttachment(middle, 0);
    wlMultiRowDmlDisabled.setLayoutData(fdlMultiRowDmlDisabled);
    wMultiRowDmlDisabled = new Button(wAdvancedComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wMultiRowDmlDisabled);
    wMultiRowDmlDisabled.setToolTipText(
        BaseMessages.getString(PKG, "DatabaseDialog.tooltip.MultiRowDmlDisabled"));
    FormData fdMultiRowDmlDisabled = new FormData();
    fdMultiRowDmlDisabled.top = new FormAttachment(wlMultiRowDmlDisabled, 0, SWT.CENTER);
    fdMultiRowDmlDisabled.left = new FormAttachment(middle, margin);
    fdMultiRowDmlDisabled.right = new FormAttachment(100, 0);
    wMultiRowDmlDisabled.setLayoutData(fdMultiRowDmlDisabled);
    lastControl = wMultiRowDmlDisabled;

    // SQL Statements to run after connecting
    //
    Label wlSqlStatements = new Label(wAdvancedComp, SWT.LEFT);
    PropsUi.setLook(wlSqlStatements);
    wlSqlStatements.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.ConnectionSQLStatements"));
    FormData fdlSqlStatements = new FormData();
    fdlSqlStatements.top = new FormAttachment(lastControl, margin);
    fdlSqlStatements.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlSqlStatements.right = new FormAttachment(100, 0);
    wlSqlStatements.setLayoutData(fdlSqlStatements);
    wSqlStatements =
        new TextVar(
            manager.getVariables(),
            wAdvancedComp,
            SWT.MULTI | SWT.LEFT | SWT.BORDER | SWT.V_SCROLL | SWT.H_SCROLL);
    PropsUi.setLook(wSqlStatements);
    FormData fdSqlStatements = new FormData();
    fdSqlStatements.top = new FormAttachment(wlSqlStatements, margin);
    fdSqlStatements.bottom = new FormAttachment(100, 0);
    fdSqlStatements.left = new FormAttachment(0, 0); // To the right of the label
    fdSqlStatements.right = new FormAttachment(100, 0);
    wSqlStatements.setLayoutData(fdSqlStatements);

    FormData fdAdvancedComp = new FormData();
    fdAdvancedComp.left = new FormAttachment(0, 0);
    fdAdvancedComp.top = new FormAttachment(0, 0);
    fdAdvancedComp.right = new FormAttachment(100, 0);
    fdAdvancedComp.bottom = new FormAttachment(100, 0);
    wAdvancedComp.setLayoutData(fdAdvancedComp);

    wAdvancedComp.layout();
    wAdvancedTab.setControl(wAdvancedComp);
  }

  private TableView addConnectionPropertiesTab(String titleKey, String labelKey, String nameKey) {
    CTabItem tab = new CTabItem(wTabFolder, SWT.NONE);
    tab.setFont(GuiResource.getInstance().getFontDefault());
    tab.setText(BaseMessages.getString(PKG, titleKey));

    Composite composite = new Composite(wTabFolder, SWT.NONE);
    PropsUi.setLook(composite);
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin() * 2;
    layout.marginHeight = PropsUi.getFormMargin() * 2;
    composite.setLayout(layout);

    ColumnInfo[] columns = {
      new ColumnInfo(BaseMessages.getString(PKG, nameKey), ColumnInfo.COLUMN_TYPE_TEXT, false),
      new ColumnInfo(
          BaseMessages.getString(PKG, "DatabaseDialog.column.Value"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false),
    };
    columns[0].setUsingVariables(true);
    columns[1].setUsingVariables(true);

    Label label = new Label(composite, SWT.LEFT | SWT.WRAP);
    PropsUi.setLook(label);
    label.setText(BaseMessages.getString(PKG, labelKey));
    FormData labelData = new FormData();
    labelData.top = new FormAttachment(0, 0);
    labelData.left = new FormAttachment(0, 0);
    labelData.right = new FormAttachment(100, 0);
    label.setLayoutData(labelData);

    TableView table =
        new TableView(
            manager.getVariables(),
            composite,
            SWT.BORDER,
            columns,
            0,
            event -> setChanged(),
            props);
    PropsUi.setLook(table);
    FormData tableData = new FormData();
    tableData.top = new FormAttachment(label, margin * 2);
    tableData.bottom = new FormAttachment(100, 0);
    tableData.left = new FormAttachment(0, 0);
    tableData.right = new FormAttachment(100, 0);
    table.setLayoutData(tableData);

    tab.setControl(composite);
    return table;
  }

  private void addSshTunnelTab() {

    CTabItem wSshTunnelTab = new CTabItem(wTabFolder, SWT.NONE);
    wSshTunnelTab.setFont(GuiResource.getInstance().getFontDefault());
    wSshTunnelTab.setText(BaseMessages.getString(PKG, "DatabaseDialog.SshTunnelTab.title"));

    // The jump hosts make this tab taller than the others: scroll rather than cut it off
    ScrolledComposite wSshTunnelScroll = new ScrolledComposite(wTabFolder, SWT.V_SCROLL);
    PropsUi.setLook(wSshTunnelScroll);
    Composite wSshTunnelComp = new Composite(wSshTunnelScroll, SWT.NONE);
    PropsUi.setLook(wSshTunnelComp);

    FormLayout sshLayout = new FormLayout();
    sshLayout.marginWidth = PropsUi.getFormMargin() * 2;
    sshLayout.marginHeight = PropsUi.getFormMargin() * 2;
    wSshTunnelComp.setLayout(sshLayout);

    // Enable SSH Tunnel checkbox
    Label wlSshTunnelEnabled = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelEnabled);
    wlSshTunnelEnabled.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelEnabled"));
    FormData fdlSshTunnelEnabled = new FormData();
    fdlSshTunnelEnabled.top = new FormAttachment(0, 0);
    fdlSshTunnelEnabled.left = new FormAttachment(0, 0);
    fdlSshTunnelEnabled.right = new FormAttachment(middle, 0);
    wlSshTunnelEnabled.setLayoutData(fdlSshTunnelEnabled);
    wSshTunnelEnabled = new Button(wSshTunnelComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wSshTunnelEnabled);
    FormData fdSshTunnelEnabled = new FormData();
    fdSshTunnelEnabled.top = new FormAttachment(wlSshTunnelEnabled, 0, SWT.CENTER);
    fdSshTunnelEnabled.left = new FormAttachment(middle, margin);
    fdSshTunnelEnabled.right = new FormAttachment(100, 0);
    wSshTunnelEnabled.setLayoutData(fdSshTunnelEnabled);
    Control lastControl = wSshTunnelEnabled;

    // SSH Host
    Label wlSshTunnelHost = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelHost);
    wlSshTunnelHost.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelHost"));
    FormData fdlSshTunnelHost = new FormData();
    fdlSshTunnelHost.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelHost.left = new FormAttachment(0, 0);
    fdlSshTunnelHost.right = new FormAttachment(middle, 0);
    wlSshTunnelHost.setLayoutData(fdlSshTunnelHost);
    wSshTunnelHost =
        new TextVar(manager.getVariables(), wSshTunnelComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wSshTunnelHost);
    FormData fdSshTunnelHost = new FormData();
    fdSshTunnelHost.top = new FormAttachment(wlSshTunnelHost, 0, SWT.CENTER);
    fdSshTunnelHost.left = new FormAttachment(middle, margin);
    fdSshTunnelHost.right = new FormAttachment(100, 0);
    wSshTunnelHost.setLayoutData(fdSshTunnelHost);
    lastControl = wSshTunnelHost;

    // SSH Port
    Label wlSshTunnelPort = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelPort);
    wlSshTunnelPort.setText(BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelPort"));
    FormData fdlSshTunnelPort = new FormData();
    fdlSshTunnelPort.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelPort.left = new FormAttachment(0, 0);
    fdlSshTunnelPort.right = new FormAttachment(middle, 0);
    wlSshTunnelPort.setLayoutData(fdlSshTunnelPort);
    wSshTunnelPort =
        new TextVar(manager.getVariables(), wSshTunnelComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wSshTunnelPort);
    FormData fdSshTunnelPort = new FormData();
    fdSshTunnelPort.top = new FormAttachment(wlSshTunnelPort, 0, SWT.CENTER);
    fdSshTunnelPort.left = new FormAttachment(middle, margin);
    fdSshTunnelPort.right = new FormAttachment(100, 0);
    wSshTunnelPort.setLayoutData(fdSshTunnelPort);
    lastControl = wSshTunnelPort;

    // SSH Username
    Label wlSshTunnelUsername = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelUsername);
    wlSshTunnelUsername.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelUsername"));
    FormData fdlSshTunnelUsername = new FormData();
    fdlSshTunnelUsername.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelUsername.left = new FormAttachment(0, 0);
    fdlSshTunnelUsername.right = new FormAttachment(middle, 0);
    wlSshTunnelUsername.setLayoutData(fdlSshTunnelUsername);
    wSshTunnelUsername =
        new TextVar(manager.getVariables(), wSshTunnelComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wSshTunnelUsername);
    FormData fdSshTunnelUsername = new FormData();
    fdSshTunnelUsername.top = new FormAttachment(wlSshTunnelUsername, 0, SWT.CENTER);
    fdSshTunnelUsername.left = new FormAttachment(middle, margin);
    fdSshTunnelUsername.right = new FormAttachment(100, 0);
    wSshTunnelUsername.setLayoutData(fdSshTunnelUsername);
    lastControl = wSshTunnelUsername;

    // SSH Password
    Label wlSshTunnelPassword = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelPassword);
    wlSshTunnelPassword.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelPassword"));
    FormData fdlSshTunnelPassword = new FormData();
    fdlSshTunnelPassword.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelPassword.left = new FormAttachment(0, 0);
    fdlSshTunnelPassword.right = new FormAttachment(middle, 0);
    wlSshTunnelPassword.setLayoutData(fdlSshTunnelPassword);
    wSshTunnelPassword =
        new TextVar(
            manager.getVariables(),
            wSshTunnelComp,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.PASSWORD);
    PropsUi.setLook(wSshTunnelPassword);
    FormData fdSshTunnelPassword = new FormData();
    fdSshTunnelPassword.top = new FormAttachment(wlSshTunnelPassword, 0, SWT.CENTER);
    fdSshTunnelPassword.left = new FormAttachment(middle, margin);
    fdSshTunnelPassword.right = new FormAttachment(100, 0);
    wSshTunnelPassword.setLayoutData(fdSshTunnelPassword);
    lastControl = wSshTunnelPassword;

    // Use Private Key checkbox
    Label wlSshTunnelUsePrivateKey = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelUsePrivateKey);
    wlSshTunnelUsePrivateKey.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelUsePrivateKey"));
    FormData fdlSshTunnelUsePrivateKey = new FormData();
    fdlSshTunnelUsePrivateKey.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelUsePrivateKey.left = new FormAttachment(0, 0);
    fdlSshTunnelUsePrivateKey.right = new FormAttachment(middle, 0);
    wlSshTunnelUsePrivateKey.setLayoutData(fdlSshTunnelUsePrivateKey);
    wSshTunnelUsePrivateKey = new Button(wSshTunnelComp, SWT.CHECK | SWT.LEFT);
    PropsUi.setLook(wSshTunnelUsePrivateKey);
    FormData fdSshTunnelUsePrivateKey = new FormData();
    fdSshTunnelUsePrivateKey.top = new FormAttachment(wlSshTunnelUsePrivateKey, 0, SWT.CENTER);
    fdSshTunnelUsePrivateKey.left = new FormAttachment(middle, margin);
    fdSshTunnelUsePrivateKey.right = new FormAttachment(100, 0);
    wSshTunnelUsePrivateKey.setLayoutData(fdSshTunnelUsePrivateKey);
    lastControl = wSshTunnelUsePrivateKey;

    // Private Key File
    wlSshTunnelPrivateKeyFile = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelPrivateKeyFile);
    wlSshTunnelPrivateKeyFile.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelPrivateKeyFile"));
    FormData fdlSshTunnelPrivateKeyFile = new FormData();
    fdlSshTunnelPrivateKeyFile.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelPrivateKeyFile.left = new FormAttachment(0, 0);
    fdlSshTunnelPrivateKeyFile.right = new FormAttachment(middle, 0);
    wlSshTunnelPrivateKeyFile.setLayoutData(fdlSshTunnelPrivateKeyFile);
    wSshTunnelPrivateKeyFile =
        new TextVar(manager.getVariables(), wSshTunnelComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wSshTunnelPrivateKeyFile);
    FormData fdSshTunnelPrivateKeyFile = new FormData();
    fdSshTunnelPrivateKeyFile.top = new FormAttachment(wlSshTunnelPrivateKeyFile, 0, SWT.CENTER);
    fdSshTunnelPrivateKeyFile.left = new FormAttachment(middle, margin);
    fdSshTunnelPrivateKeyFile.right = new FormAttachment(100, 0);
    wSshTunnelPrivateKeyFile.setLayoutData(fdSshTunnelPrivateKeyFile);
    lastControl = wSshTunnelPrivateKeyFile;

    // Passphrase
    wlSshTunnelPassphrase = new Label(wSshTunnelComp, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelPassphrase);
    wlSshTunnelPassphrase.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelPassphrase"));
    FormData fdlSshTunnelPassphrase = new FormData();
    fdlSshTunnelPassphrase.top = new FormAttachment(lastControl, margin);
    fdlSshTunnelPassphrase.left = new FormAttachment(0, 0);
    fdlSshTunnelPassphrase.right = new FormAttachment(middle, 0);
    wlSshTunnelPassphrase.setLayoutData(fdlSshTunnelPassphrase);
    wSshTunnelPassphrase =
        new TextVar(
            manager.getVariables(),
            wSshTunnelComp,
            SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.PASSWORD);
    PropsUi.setLook(wSshTunnelPassphrase);
    FormData fdSshTunnelPassphrase = new FormData();
    fdSshTunnelPassphrase.top = new FormAttachment(wlSshTunnelPassphrase, 0, SWT.CENTER);
    fdSshTunnelPassphrase.left = new FormAttachment(middle, margin);
    fdSshTunnelPassphrase.right = new FormAttachment(100, 0);
    wSshTunnelPassphrase.setLayoutData(fdSshTunnelPassphrase);
    lastControl = addSshTunnelJumpHosts(wSshTunnelComp, wSshTunnelPassphrase);

    // Informational note about the ${sshTunnel.localPort} variable for manual JDBC URLs
    Label wlSshTunnelLocalPortInfo = new Label(wSshTunnelComp, SWT.LEFT | SWT.WRAP);
    PropsUi.setLook(wlSshTunnelLocalPortInfo);
    wlSshTunnelLocalPortInfo.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelLocalPortInfo"));
    FormData fdlSshTunnelLocalPortInfo = new FormData();
    fdlSshTunnelLocalPortInfo.top = new FormAttachment(lastControl, margin * 2);
    fdlSshTunnelLocalPortInfo.left = new FormAttachment(middle, margin);
    fdlSshTunnelLocalPortInfo.right = new FormAttachment(100, 0);
    wlSshTunnelLocalPortInfo.setLayoutData(fdlSshTunnelLocalPortInfo);

    wSshTunnelScroll.setContent(wSshTunnelComp);
    wSshTunnelScroll.setExpandHorizontal(true);
    wSshTunnelScroll.setExpandVertical(true);
    // Only scroll vertically: the wrapping labels take the width they are given
    wSshTunnelScroll.addListener(
        SWT.Resize,
        event ->
            wSshTunnelScroll.setMinHeight(
                wSshTunnelComp.computeSize(wSshTunnelScroll.getClientArea().width, SWT.DEFAULT).y));

    wSshTunnelComp.layout();
    wSshTunnelTab.setControl(wSshTunnelScroll);
  }

  /**
   * Adds the jump hosts below {@code lastControl}: an ordered list with buttons to add, remove and
   * move them, and the fields of the selected jump host.
   *
   * @return the last control added
   */
  private Control addSshTunnelJumpHosts(Composite parent, Control lastControl) {
    Label wlSshTunnelJumpHosts = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlSshTunnelJumpHosts);
    wlSshTunnelJumpHosts.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelJumpHosts"));
    FormData fdlSshTunnelJumpHosts = new FormData();
    fdlSshTunnelJumpHosts.top = new FormAttachment(lastControl, margin * 3);
    fdlSshTunnelJumpHosts.left = new FormAttachment(0, 0);
    fdlSshTunnelJumpHosts.right = new FormAttachment(middle, 0);
    wlSshTunnelJumpHosts.setLayoutData(fdlSshTunnelJumpHosts);

    // Created in tab order: the list, then the buttons next to it
    wSshTunnelJumpHostList =
        new org.eclipse.swt.widgets.List(parent, SWT.SINGLE | SWT.BORDER | SWT.V_SCROLL);
    PropsUi.setLook(wSshTunnelJumpHostList);
    wSshTunnelJumpHostAdd =
        newSshTunnelJumpHostButton(parent, "DatabaseDialog.button.SshTunnelJumpHostAdd");
    wSshTunnelJumpHostRemove =
        newSshTunnelJumpHostButton(parent, "DatabaseDialog.button.SshTunnelJumpHostRemove");
    wSshTunnelJumpHostUp =
        newSshTunnelJumpHostButton(parent, "DatabaseDialog.button.SshTunnelJumpHostUp");
    wSshTunnelJumpHostDown =
        newSshTunnelJumpHostButton(parent, "DatabaseDialog.button.SshTunnelJumpHostDown");

    Button[] buttons = {
      wSshTunnelJumpHostAdd, wSshTunnelJumpHostRemove, wSshTunnelJumpHostUp, wSshTunnelJumpHostDown
    };
    int buttonWidth = 0;
    for (Button button : buttons) {
      buttonWidth = Math.max(buttonWidth, button.computeSize(SWT.DEFAULT, SWT.DEFAULT).x);
    }
    Control above = null;
    for (Button button : buttons) {
      FormData fdButton = new FormData();
      fdButton.top =
          above == null
              ? new FormAttachment(wlSshTunnelJumpHosts, 0, SWT.TOP)
              : new FormAttachment(above, margin);
      fdButton.right = new FormAttachment(100, 0);
      fdButton.width = buttonWidth;
      button.setLayoutData(fdButton);
      above = button;
    }

    FormData fdSshTunnelJumpHostList = new FormData();
    fdSshTunnelJumpHostList.top = new FormAttachment(wlSshTunnelJumpHosts, 0, SWT.TOP);
    fdSshTunnelJumpHostList.left = new FormAttachment(middle, margin);
    fdSshTunnelJumpHostList.right = new FormAttachment(wSshTunnelJumpHostAdd, -margin);
    fdSshTunnelJumpHostList.bottom = new FormAttachment(wSshTunnelJumpHostDown, 0, SWT.BOTTOM);
    wSshTunnelJumpHostList.setLayoutData(fdSshTunnelJumpHostList);

    Label wlSshTunnelJumpHostsInfo = new Label(parent, SWT.LEFT | SWT.WRAP);
    PropsUi.setLook(wlSshTunnelJumpHostsInfo);
    wlSshTunnelJumpHostsInfo.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.label.SshTunnelJumpHostsInfo"));
    FormData fdlSshTunnelJumpHostsInfo = new FormData();
    fdlSshTunnelJumpHostsInfo.top = new FormAttachment(wSshTunnelJumpHostList, margin);
    fdlSshTunnelJumpHostsInfo.left = new FormAttachment(middle, margin);
    fdlSshTunnelJumpHostsInfo.right = new FormAttachment(100, 0);
    wlSshTunnelJumpHostsInfo.setLayoutData(fdlSshTunnelJumpHostsInfo);

    // The fields of the selected jump host
    wlSshTunnelJumpHostHost =
        addSshTunnelLabel(
            parent, "DatabaseDialog.label.SshTunnelJumpHostHost", wlSshTunnelJumpHostsInfo);
    wSshTunnelJumpHostHost =
        new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    placeSshTunnelControl(wSshTunnelJumpHostHost, wlSshTunnelJumpHostHost);

    wlSshTunnelJumpHostPort =
        addSshTunnelLabel(
            parent, "DatabaseDialog.label.SshTunnelJumpHostPort", wSshTunnelJumpHostHost);
    wSshTunnelJumpHostPort =
        new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    placeSshTunnelControl(wSshTunnelJumpHostPort, wlSshTunnelJumpHostPort);

    wlSshTunnelJumpHostUsername =
        addSshTunnelLabel(
            parent, "DatabaseDialog.label.SshTunnelJumpHostUsername", wSshTunnelJumpHostPort);
    wSshTunnelJumpHostUsername =
        new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    placeSshTunnelControl(wSshTunnelJumpHostUsername, wlSshTunnelJumpHostUsername);

    wlSshTunnelJumpHostAuthentication =
        addSshTunnelLabel(
            parent,
            "DatabaseDialog.label.SshTunnelJumpHostAuthentication",
            wSshTunnelJumpHostUsername);
    wSshTunnelJumpHostAuthentication = new Combo(parent, SWT.READ_ONLY | SWT.BORDER);
    wSshTunnelJumpHostAuthentication.setItems(
        IEnumHasCodeAndDescription.getDescriptions(SshAuthenticationMethod.class));
    placeSshTunnelControl(wSshTunnelJumpHostAuthentication, wlSshTunnelJumpHostAuthentication);

    wlSshTunnelJumpHostPassword =
        addSshTunnelLabel(
            parent,
            "DatabaseDialog.label.SshTunnelJumpHostPassword",
            wSshTunnelJumpHostAuthentication);
    wSshTunnelJumpHostPassword =
        new TextVar(
            manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.PASSWORD);
    placeSshTunnelControl(wSshTunnelJumpHostPassword, wlSshTunnelJumpHostPassword);

    wlSshTunnelJumpHostPrivateKeyFile =
        addSshTunnelLabel(
            parent,
            "DatabaseDialog.label.SshTunnelJumpHostPrivateKeyFile",
            wSshTunnelJumpHostPassword);
    wSshTunnelJumpHostPrivateKeyFile =
        new TextVar(manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    placeSshTunnelControl(wSshTunnelJumpHostPrivateKeyFile, wlSshTunnelJumpHostPrivateKeyFile);

    wlSshTunnelJumpHostPassphrase =
        addSshTunnelLabel(
            parent,
            "DatabaseDialog.label.SshTunnelJumpHostPassphrase",
            wSshTunnelJumpHostPrivateKeyFile);
    wSshTunnelJumpHostPassphrase =
        new TextVar(
            manager.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.PASSWORD);
    placeSshTunnelControl(wSshTunnelJumpHostPassphrase, wlSshTunnelJumpHostPassphrase);

    return wSshTunnelJumpHostPassphrase;
  }

  private Button newSshTunnelJumpHostButton(Composite parent, String key) {
    Button button = new Button(parent, SWT.PUSH);
    PropsUi.setLook(button);
    button.setText(BaseMessages.getString(PKG, key));
    return button;
  }

  private Label addSshTunnelLabel(Composite parent, String key, Control above) {
    Label label = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(label);
    label.setText(BaseMessages.getString(PKG, key));
    FormData fdLabel = new FormData();
    fdLabel.top = new FormAttachment(above, margin);
    fdLabel.left = new FormAttachment(0, 0);
    fdLabel.right = new FormAttachment(middle, 0);
    label.setLayoutData(fdLabel);
    return label;
  }

  private void placeSshTunnelControl(Control control, Label label) {
    PropsUi.setLook(control);
    FormData fdControl = new FormData();
    fdControl.top = new FormAttachment(label, 0, SWT.CENTER);
    fdControl.left = new FormAttachment(middle, margin);
    fdControl.right = new FormAttachment(100, 0);
    control.setLayoutData(fdControl);
  }

  /** Fills the list from the editor's copy of the jump hosts and selects {@code index}. */
  private void refreshSshTunnelJumpHostList(int index) {
    wSshTunnelJumpHostList.removeAll();
    for (int i = 0; i < sshTunnelJumpHosts.size(); i++) {
      wSshTunnelJumpHostList.add(describeSshTunnelJumpHost(i));
    }
    if (index >= 0 && index < sshTunnelJumpHosts.size()) {
      wSshTunnelJumpHostList.select(index);
      wSshTunnelJumpHostList.showSelection();
    }
    loadSelectedSshTunnelJumpHost();
  }

  /** The list entry of a jump host: its position, then user@host:port. */
  private String describeSshTunnelJumpHost(int index) {
    SshJumpHost jumpHost = sshTunnelJumpHosts.get(index);
    String description;
    if (Utils.isEmpty(jumpHost.getHost())) {
      description = BaseMessages.getString(PKG, "DatabaseDialog.SshTunnelJumpHost.NoHost");
    } else {
      description = jumpHost.getHost();
      if (!Utils.isEmpty(jumpHost.getUsername())) {
        description = jumpHost.getUsername() + "@" + description;
      }
      if (!Utils.isEmpty(jumpHost.getPort())) {
        description += ":" + jumpHost.getPort();
      }
    }
    return (index + 1) + ". " + description;
  }

  /** Shows the selected jump host in the fields, or empty fields when none is selected. */
  private void loadSelectedSshTunnelJumpHost() {
    int index = wSshTunnelJumpHostList.getSelectionIndex();
    SshJumpHost jumpHost =
        index >= 0 && index < sshTunnelJumpHosts.size()
            ? sshTunnelJumpHosts.get(index)
            : new SshJumpHost();
    SshAuthenticationMethod method =
        jumpHost.getAuthenticationMethod() == null
            ? SshAuthenticationMethod.PASSWORD
            : jumpHost.getAuthenticationMethod();
    loadingSshTunnelJumpHost = true;
    try {
      wSshTunnelJumpHostHost.setText(Const.NVL(jumpHost.getHost(), ""));
      wSshTunnelJumpHostPort.setText(Const.NVL(jumpHost.getPort(), ""));
      wSshTunnelJumpHostUsername.setText(Const.NVL(jumpHost.getUsername(), ""));
      wSshTunnelJumpHostAuthentication.select(method.getIndex());
      wSshTunnelJumpHostPassword.setText(Const.NVL(jumpHost.getPassword(), ""));
      wSshTunnelJumpHostPrivateKeyFile.setText(Const.NVL(jumpHost.getPrivateKeyFile(), ""));
      wSshTunnelJumpHostPassphrase.setText(Const.NVL(jumpHost.getPassphrase(), ""));
    } finally {
      loadingSshTunnelJumpHost = false;
    }
    enableSshTunnelFields();
  }

  /**
   * Copies the fields into the selected jump host.
   *
   * @return true if a jump host changed, false while the fields are being filled or none is
   *     selected
   */
  private boolean storeSelectedSshTunnelJumpHost() {
    int index = wSshTunnelJumpHostList.getSelectionIndex();
    if (loadingSshTunnelJumpHost || index < 0 || index >= sshTunnelJumpHosts.size()) {
      return false;
    }
    SshJumpHost jumpHost = sshTunnelJumpHosts.get(index);
    jumpHost.setHost(wSshTunnelJumpHostHost.getText());
    jumpHost.setPort(wSshTunnelJumpHostPort.getText());
    jumpHost.setUsername(wSshTunnelJumpHostUsername.getText());
    jumpHost.setAuthenticationMethod(getSshTunnelJumpHostAuthentication());
    jumpHost.setPassword(wSshTunnelJumpHostPassword.getText());
    jumpHost.setPrivateKeyFile(wSshTunnelJumpHostPrivateKeyFile.getText());
    jumpHost.setPassphrase(wSshTunnelJumpHostPassphrase.getText());
    wSshTunnelJumpHostList.setItem(index, describeSshTunnelJumpHost(index));
    if (wSshTunnelJumpHostList.getSelectionIndex() != index) {
      wSshTunnelJumpHostList.select(index);
    }
    enableSshTunnelFields();
    return true;
  }

  private SshAuthenticationMethod getSshTunnelJumpHostAuthentication() {
    return IEnumHasCodeAndDescription.lookupDescription(
        SshAuthenticationMethod.class,
        wSshTunnelJumpHostAuthentication.getText(),
        SshAuthenticationMethod.PASSWORD);
  }

  private void addSshTunnelJumpHost() {
    SshJumpHost jumpHost = new SshJumpHost();
    jumpHost.setPort("22");
    sshTunnelJumpHosts.add(jumpHost);
    refreshSshTunnelJumpHostList(sshTunnelJumpHosts.size() - 1);
    wSshTunnelJumpHostHost.setFocus();
  }

  /**
   * @return true if the selected jump host was removed
   */
  private boolean removeSshTunnelJumpHost() {
    int index = wSshTunnelJumpHostList.getSelectionIndex();
    if (index < 0 || index >= sshTunnelJumpHosts.size()) {
      return false;
    }
    sshTunnelJumpHosts.remove(index);
    refreshSshTunnelJumpHostList(Math.min(index, sshTunnelJumpHosts.size() - 1));
    return true;
  }

  /**
   * Moves the selected jump host {@code offset} places, -1 is up.
   *
   * @return true if it moved
   */
  private boolean moveSshTunnelJumpHost(int offset) {
    int index = wSshTunnelJumpHostList.getSelectionIndex();
    int target = index + offset;
    if (index < 0 || target < 0 || target >= sshTunnelJumpHosts.size()) {
      return false;
    }
    Collections.swap(sshTunnelJumpHosts, index, target);
    refreshSshTunnelJumpHostList(target);
    return true;
  }

  private void enableSshTunnelFields() {
    boolean enabled = wSshTunnelEnabled.getSelection();
    boolean usePrivateKey = wSshTunnelUsePrivateKey.getSelection();

    wSshTunnelHost.setEnabled(enabled);
    wSshTunnelPort.setEnabled(enabled);
    wSshTunnelUsername.setEnabled(enabled);
    wSshTunnelPassword.setEnabled(enabled && !usePrivateKey);
    wSshTunnelUsePrivateKey.setEnabled(enabled);
    wSshTunnelPrivateKeyFile.setEnabled(enabled && usePrivateKey);
    wSshTunnelPassphrase.setEnabled(enabled && usePrivateKey);
    wlSshTunnelPrivateKeyFile.setEnabled(enabled && usePrivateKey);
    wlSshTunnelPassphrase.setEnabled(enabled && usePrivateKey);

    int selected = wSshTunnelJumpHostList.getSelectionIndex();
    boolean jumpHostSelected = enabled && selected >= 0;
    boolean jumpHostKey =
        jumpHostSelected
            && getSshTunnelJumpHostAuthentication() == SshAuthenticationMethod.PRIVATE_KEY;
    wSshTunnelJumpHostList.setEnabled(enabled);
    wSshTunnelJumpHostAdd.setEnabled(enabled);
    wSshTunnelJumpHostRemove.setEnabled(jumpHostSelected);
    wSshTunnelJumpHostUp.setEnabled(jumpHostSelected && selected > 0);
    wSshTunnelJumpHostDown.setEnabled(jumpHostSelected && selected < sshTunnelJumpHosts.size() - 1);
    wlSshTunnelJumpHostHost.setEnabled(jumpHostSelected);
    wSshTunnelJumpHostHost.setEnabled(jumpHostSelected);
    wlSshTunnelJumpHostPort.setEnabled(jumpHostSelected);
    wSshTunnelJumpHostPort.setEnabled(jumpHostSelected);
    wlSshTunnelJumpHostUsername.setEnabled(jumpHostSelected);
    wSshTunnelJumpHostUsername.setEnabled(jumpHostSelected);
    wlSshTunnelJumpHostAuthentication.setEnabled(jumpHostSelected);
    wSshTunnelJumpHostAuthentication.setEnabled(jumpHostSelected);
    wlSshTunnelJumpHostPassword.setEnabled(jumpHostSelected && !jumpHostKey);
    wSshTunnelJumpHostPassword.setEnabled(jumpHostSelected && !jumpHostKey);
    wlSshTunnelJumpHostPrivateKeyFile.setEnabled(jumpHostKey);
    wSshTunnelJumpHostPrivateKeyFile.setEnabled(jumpHostKey);
    wlSshTunnelJumpHostPassphrase.setEnabled(jumpHostKey);
    wSshTunnelJumpHostPassphrase.setEnabled(jumpHostKey);
  }

  private void enableFields() {
    boolean manualUrl = false;
    if (wManualUrl != null) {
      manualUrl =
          StringUtils.isNotEmpty(wManualUrl.getText())
              && StringUtils.isNotBlank(wManualUrl.getText());
    }

    // Also enable/disable the custom native fields
    //
    guiCompositeWidgets.enableWidgets(
        getMetadata().getIDatabase(), DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID, !manualUrl);

    // enableWidgets() covers labels and widgets, not action controls
    Control defaultPortButton =
        guiCompositeWidgets.getActionWidgetsMap().get(BaseDatabaseMeta.ELEMENT_ID_PORT);
    if (defaultPortButton != null && !defaultPortButton.isDisposed()) {
      defaultPortButton.setEnabled(!manualUrl);
    }
  }

  private void test() {
    DatabaseMeta meta = new DatabaseMeta();
    getWidgetsContent(meta);
    //    boolean hideUrl = shouldHideUrlForDatabase(meta);
    testConnection(getShell(), manager.getVariables(), meta, meta.isHideUrlInTestConnection());
  }

  private void explore() {
    if (!canExploreDatabase()) {
      return;
    }
    DatabaseMeta meta = new DatabaseMeta();
    getWidgetsContent(meta);
    try {
      DatabaseExplorerDialog dialog =
          new DatabaseExplorerDialog(
              getShell(),
              SWT.NONE,
              manager.getVariables(),
              meta,
              manager.getSerializer().loadAll(),
              true,
              true);
      dialog.open();
    } catch (Exception e) {
      new ErrorDialog(getShell(), "Error", "Error exploring database", e);
    }
  }

  private void openInDatabase() {
    if (!canExploreDatabase()) {
      return;
    }
    DatabaseMeta meta = new DatabaseMeta();
    getWidgetsContent(meta);
    if (StringUtils.isBlank(meta.getName())) {
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_ERROR);
      box.setText(BaseMessages.getString(PKG, "DatabaseDialog.OpenInDatabase.NameRequired.Title"));
      box.setMessage(
          BaseMessages.getString(PKG, "DatabaseDialog.OpenInDatabase.NameRequired.Message"));
      box.open();
      return;
    }
    DatabaseWorkbenchViews.openInDatabase(hopGui, meta, "");
  }

  private boolean canExploreDatabase() {
    if (!getMetadata().isExploringDisabled()) {
      return true;
    }
    MessageBox mb = new MessageBox(getShell(), SWT.OK | SWT.ICON_ERROR);
    mb.setText(BaseMessages.getString(PKG, "DatabaseDialog.Exploring.Disabled.title"));
    mb.setMessage(BaseMessages.getString(PKG, "DatabaseDialog.Exploring.Disabled.description"));
    mb.open();
    return false;
  }

  private void onHelpDatabaseType() {
    PluginRegistry registry = PluginRegistry.getInstance();
    String name = wConnectionType.getText();
    for (IPlugin plugin : registry.getPlugins(DatabasePluginType.class)) {
      if (plugin.getName().equals(name)) {
        HelpUtils.openHelp(getShell(), plugin);
        break;
      }
    }
  }

  @Override
  public void setWidgetsContent() {

    DatabaseMeta databaseMeta = this.getMetadata();

    wName.setText(Const.NVL(databaseMeta.getName(), ""));
    String connectionType = Const.NVL(databaseMeta.getPluginName(), "");
    if (Utils.isEmpty(connectionType) && !Utils.isEmpty(databaseMeta.getPluginId())) {
      IPlugin plugin =
          PluginRegistry.getInstance()
              .findPluginWithId(DatabasePluginType.class, databaseMeta.getPluginId());
      if (plugin != null) {
        connectionType = plugin.getName();
      }
    }
    wConnectionType.setText(connectionType);
    int typeIndex = Const.indexOfString(connectionType, wConnectionType.getItems());
    if (typeIndex < 0) {
      String[] items = wConnectionType.getItems();
      for (int i = 0; i < items.length; i++) {
        if (items[i].equalsIgnoreCase(connectionType)) {
          typeIndex = i;
          break;
        }
      }
    }
    if (typeIndex >= 0) {
      wConnectionType.select(typeIndex);
    }

    if (wUsername != null) {
      wUsername.setText(Const.NVL(databaseMeta.getUsername(), ""));
    }
    if (wPassword != null) {
      wPassword.setText(Const.NVL(databaseMeta.getPassword(), ""));
    }

    guiCompositeWidgets.setWidgetsContents(
        databaseMeta.getIDatabase(),
        wDatabaseSpecificComp,
        DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);

    // The widgets now hold the values of this connection, so a database plugin can adjust which of
    // its own widgets apply.
    //
    pluginWidgetsListener().ifPresent(listener -> listener.widgetsPopulated(guiCompositeWidgets));

    if (wManualUrl != null) {
      wManualUrl.setText(Const.NVL(databaseMeta.getManualUrl(), ""));
    }
    wSupportsBoolean.setSelection(databaseMeta.supportsBooleanDataType());
    wSupportsTimestamp.setSelection(databaseMeta.supportsTimestampDataType());
    wQuoteAll.setSelection(databaseMeta.isQuoteAllFields());
    wForceLowercase.setSelection(databaseMeta.isForcingIdentifiersToLowerCase());
    wForceUppercase.setSelection(databaseMeta.isForcingIdentifiersToUpperCase());
    wPreserveCase.setSelection(databaseMeta.preserveReservedCase());
    wPreferredSchema.setText(Const.NVL(databaseMeta.getPreferredSchemaName(), ""));
    String contractOverride = databaseMeta.getBatchFailureContractOverride();
    BatchFailureContract contract = BatchFailureContract.lookupCode(contractOverride);
    if (contract != null) {
      wBatchFailureContract.setText(contract.getDescription());
    } else if (!Utils.isEmpty(contractOverride)) {
      wBatchFailureContract.setText(contractOverride);
    } else {
      wBatchFailureContract.select(0);
    }
    wMultiRowDmlDisabled.setSelection(databaseMeta.isMultiRowDmlDisabled());
    updateJdbcBindingTab(
        databaseMeta.getIDatabase() instanceof BaseDatabaseMeta database ? database : null);
    wSqlStatements.setText(Const.NVL(databaseMeta.getConnectSql(), ""));

    populateConnectionProperties(wOptions, databaseMeta.getExtraOptionsMap());
    populateConnectionProperties(wClientInfo, databaseMeta.getClientInfoMap());

    // SSH Tunnel fields
    wSshTunnelEnabled.setSelection(databaseMeta.isSshTunnelEnabled());
    wSshTunnelHost.setText(Const.NVL(databaseMeta.getSshTunnelHost(), ""));
    wSshTunnelPort.setText(Const.NVL(databaseMeta.getSshTunnelPort(), "22"));
    wSshTunnelUsername.setText(Const.NVL(databaseMeta.getSshTunnelUsername(), ""));
    wSshTunnelPassword.setText(Const.NVL(databaseMeta.getSshTunnelPassword(), ""));
    wSshTunnelUsePrivateKey.setSelection(databaseMeta.isSshTunnelUsePrivateKey());
    wSshTunnelPrivateKeyFile.setText(Const.NVL(databaseMeta.getSshTunnelPrivateKeyFile(), ""));
    wSshTunnelPassphrase.setText(Const.NVL(databaseMeta.getSshTunnelPassphrase(), ""));
    sshTunnelJumpHosts.clear();
    for (SshJumpHost jumpHost : databaseMeta.getSshTunnelJumpHosts()) {
      sshTunnelJumpHosts.add(new SshJumpHost(jumpHost));
    }
    refreshSshTunnelJumpHostList(sshTunnelJumpHosts.isEmpty() ? -1 : 0);

    updateDriverInfo();
    enableFields();
    enableSshTunnelFields();
  }

  private static void populateConnectionProperties(
      TableView table, Map<String, String> properties) {
    table.removeAll();
    List<String> names = new ArrayList<>(properties.keySet());
    Collections.sort(names);
    for (String name : names) {
      TableItem item = new TableItem(table.table, SWT.NONE);
      item.setText(1, name);
      item.setText(2, Const.NVL(properties.get(name), ""));
    }
    table.removeEmptyRows();
    table.setRowNums();
    table.optWidth(true);
  }

  private static void copyClientInfoAttributes(IDatabase source, IDatabase target) {
    // The editor rebuilds the plugin metadata on save and on type changes. Carry over the
    // settings for every type, even though only the current type is shown in the table.
    Map<String, String> sourceAttributes = source.getAttributes();
    Map<String, String> targetAttributes = target.getAttributes();
    if (sourceAttributes == targetAttributes) {
      return;
    }
    String prefix = BaseDatabaseMeta.ATTRIBUTE_PREFIX_EXTRA_CLIENTINFO;
    targetAttributes.keySet().removeIf(attribute -> attribute.startsWith(prefix));
    sourceAttributes.forEach(
        (attribute, value) -> {
          if (attribute.startsWith(prefix)) {
            targetAttributes.put(attribute, value);
          }
        });
  }

  @Override
  public void getWidgetsContent(DatabaseMeta meta) {

    IDatabase sourceDatabase = getMetadata().getIDatabase();
    meta.setName(wName.getText());
    meta.setDatabaseType(wConnectionType.getText());
    copyClientInfoAttributes(sourceDatabase, meta.getIDatabase());

    // Get the database specific information
    //
    guiCompositeWidgets.getWidgetsContents(
        meta.getIDatabase(), DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);

    meta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    if (wManualUrl != null) {
      meta.setManualUrl(wManualUrl.getText());
    } else {
      // Initialize excluded manual URL field with empty string to prevent null pointer exceptions
      meta.setManualUrl("");
    }
    if (wUsername != null) {
      meta.setUsername(wUsername.getText());
    } else {
      // Initialize excluded username field with empty string
      meta.setUsername("");
    }
    if (wPassword != null) {
      meta.setPassword(wPassword.getText());
    } else {
      // Initialize excluded password field with empty string
      meta.setPassword("");
    }
    meta.setSupportsBooleanDataType(wSupportsBoolean.getSelection());
    meta.setSupportsTimestampDataType(wSupportsTimestamp.getSelection());
    meta.setQuoteAllFields(wQuoteAll.getSelection());
    meta.setForcingIdentifiersToLowerCase(wForceLowercase.getSelection());
    meta.setForcingIdentifiersToUpperCase(wForceUppercase.getSelection());
    meta.setPreserveReservedCase(wPreserveCase.getSelection());
    meta.setPreferredSchemaName(wPreferredSchema.getText());
    String contractText = wBatchFailureContract.getText();
    BatchFailureContract contract =
        IEnumHasCodeAndDescription.lookupDescription(
            BatchFailureContract.class,
            contractText,
            BatchFailureContract.lookupCode(contractText));
    if (contract != null) {
      meta.setBatchFailureContractOverride(contract.getCode());
    } else if (Utils.isEmpty(contractText)
        || contractText.equals(
            BaseMessages.getString(PKG, "DatabaseDialog.BatchFailureContract.Automatic"))) {
      meta.setBatchFailureContractOverride(null);
    } else {
      // A variable expression, resolved when the connection is used.
      meta.setBatchFailureContractOverride(contractText);
    }
    meta.setMultiRowDmlDisabled(wMultiRowDmlDisabled.getSelection());
    if (jdbcBindingWidgets != null
        && meta.getIDatabase() instanceof BaseDatabaseMeta bindingOptions) {
      final var widgetsData = new JdbcBindingOptions();
      widgetsData.setCachePreparedStatementParameterTypes(
          bindingOptions.isCachePreparedStatementParameterTypes());
      jdbcBindingWidgets.getWidgetsContents(
          widgetsData, JdbcBindingOptions.GUI_JDBC_BINDING_PARENT_ID);
      bindingOptions.setCachePreparedStatementParameterTypes(
          widgetsData.isCachePreparedStatementParameterTypes());
    }
    meta.setConnectSql(wSqlStatements.getText());

    meta.getExtraOptions().clear();
    for (int i = 0; i < wOptions.nrNonEmpty(); i++) {
      TableItem item = wOptions.getNonEmpty(i);
      String option = item.getText(1);
      String value = item.getText(2);
      meta.addExtraOption(meta.getPluginId(), option, value);
    }

    wClientInfo.applyOSXChanges();
    meta.removeClientInfo();
    for (TableItem item : wClientInfo.getNonEmptyItems()) {
      String name = item.getText(1);
      if (!StringUtils.isBlank(name)) {
        meta.addClientInfo(meta.getPluginId(), name, item.getText(2));
      }
    }

    // SSH Tunnel fields
    meta.setSshTunnelEnabled(wSshTunnelEnabled.getSelection());
    meta.setSshTunnelHost(wSshTunnelHost.getText());
    meta.setSshTunnelPort(wSshTunnelPort.getText());
    meta.setSshTunnelUsername(wSshTunnelUsername.getText());
    meta.setSshTunnelPassword(wSshTunnelPassword.getText());
    meta.setSshTunnelUsePrivateKey(wSshTunnelUsePrivateKey.getSelection());
    meta.setSshTunnelPrivateKeyFile(wSshTunnelPrivateKeyFile.getText());
    meta.setSshTunnelPassphrase(wSshTunnelPassphrase.getText());
    List<SshJumpHost> jumpHosts = new ArrayList<>();
    for (SshJumpHost jumpHost : sshTunnelJumpHosts) {
      jumpHosts.add(new SshJumpHost(jumpHost));
    }
    meta.setSshTunnelJumpHosts(jumpHosts);
  }

  /** Updates the displayed driver information, including the driver name and version. */
  protected void updateDriverInfo() {
    String driverName;
    String driverVersion = null;
    boolean driverLoaded = false;
    IDatabase database = null;
    try {
      DatabaseMeta databaseMeta = new DatabaseMeta();
      this.getWidgetsContent(databaseMeta);
      database = databaseMeta.getIDatabase();

      driverName = databaseMeta.getDriverClass(getVariables());
      if (!Utils.isEmpty(driverName)) {
        ClassLoader classLoader = database.getClass().getClassLoader();
        Class<? extends Driver> driverClass =
            classLoader.loadClass(driverName).asSubclass(Driver.class);
        driverVersion = getDriverVersion(driverClass);
        driverLoaded = true;
      }
    } catch (Exception e) {
      driverName = "No driver installed";
    }

    wDriverInfo.setText(driverName + (driverVersion != null ? " (" + driverVersion + ")" : ""));
    updateDownloadButton(database, driverLoaded);
  }

  /**
   * Show the "Download driver" button only when the selected database type declares a downloadable
   * driver ({@link IDatabase#getDriverDownload()}) and that driver isn't loadable yet.
   */
  private void updateDownloadButton(IDatabase database, boolean driverLoaded) {
    if (wbDownloadDriver == null || wbDownloadDriver.isDisposed()) {
      return;
    }
    boolean show = !driverLoaded && database != null && database.getDriverDownload() != null;
    wbDownloadDriver.setVisible(show);
  }

  /** Download + install the JDBC driver for the currently selected database type. */
  private void downloadDriver() {
    try {
      DatabaseMeta databaseMeta = new DatabaseMeta();
      this.getWidgetsContent(databaseMeta);
      IDatabase database = databaseMeta.getIDatabase();
      DriverDownload download = database == null ? null : database.getDriverDownload();
      if (download == null) {
        return;
      }
      JdbcDriverDownloadDialog dialog =
          new JdbcDriverDownloadDialog(
              getShell(), databaseMeta.getPluginId(), databaseMeta.getPluginName(), download);
      if (dialog.open()) {
        // The dialog hot-loads the driver into the plugin classloader, so refresh the label - it
        // may already be available without a restart.
        updateDriverInfo();
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "JdbcDriverDownloadDialog.Error.Title"),
          BaseMessages.getString(PKG, "JdbcDriverDownloadDialog.Error.Generic"),
          e);
    }
  }

  /**
   * Retrieves the version information for the specified JDBC driver class.
   *
   * @param driverClass The JDBC driver class for which to retrieve the version information.
   * @return The driver version as a string, or null if the version cannot be determined.
   */
  private static @Nullable String getDriverVersion(Class<? extends Driver> driverClass) {
    String version = driverClass.getPackage().getImplementationVersion();
    if (version != null) {
      return version;
    }
    try {
      Driver driver = driverClass.getDeclaredConstructor().newInstance();
      return driver.getMajorVersion() + "." + driver.getMinorVersion();
    } catch (Exception e) {
      // Ignore - version could not be determined
      return null;
    }
  }

  /** Test the database connection */
  public static void testConnection(Shell shell, IVariables variables, DatabaseMeta databaseMeta) {
    testConnection(shell, variables, databaseMeta, false);
  }

  /**
   * Test the database connection with option to hide sensitive URL information
   *
   * @param shell The shell for the dialog
   * @param variables The variables to use
   * @param databaseMeta The database metadata
   * @param hideUrl Whether to hide URL information from the test results
   */
  public static void testConnection(
      Shell shell, IVariables variables, DatabaseMeta databaseMeta, boolean hideUrl) {
    if (databaseMeta.isTestable()) {
      String[] remarks = databaseMeta.checkParameters();
      if (remarks.length == 0) {
        // Get a "test" report from this database
        DatabaseTestResults databaseTestResults = databaseMeta.testConnectionSuccess(variables);
        String message = databaseTestResults.getMessage();

        // Hide URL information if requested
        if (hideUrl && message != null) {
          message = hideUrlInMessage(message, databaseMeta, variables);
        }
        boolean success = databaseTestResults.isSuccess();
        String title =
            success
                ? BaseMessages.getString(PKG, "DatabaseDialog.DatabaseConnectionTestSuccess.title")
                : BaseMessages.getString(PKG, "DatabaseDialog.DatabaseConnectionTest.title");
        if (success && message.contains(Const.CR)) {
          message =
              message.substring(0, message.indexOf(Const.CR))
                  + Const.CR
                  + message.substring(message.indexOf(Const.CR));
          message = message.substring(0, message.lastIndexOf(Const.CR));
        }
        ShowMessageDialog msgDialog =
            new ShowMessageDialog(
                shell,
                (success ? SWT.ICON_INFORMATION : SWT.ICON_ERROR) | SWT.OK | SWT.APPLICATION_MODAL,
                title,
                message,
                message.length() > 300);
        msgDialog.open();
      } else {
        String message = "";
        for (String remark : remarks) {
          message += "    * " + remark + Const.CR;
        }

        MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR | SWT.APPLICATION_MODAL);
        mb.setText(BaseMessages.getString(PKG, "DatabaseDialog.ErrorParameters2.title"));
        mb.setMessage(
            BaseMessages.getString(PKG, "DatabaseDialog.ErrorParameters2.description", message));
        mb.open();
      }
    } else {
      String message = databaseMeta.getPluginName();
      MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR | SWT.APPLICATION_MODAL);
      mb.setText(BaseMessages.getString(PKG, "DatabaseDialog.Testing.Disabled.title"));
      mb.setMessage(
          BaseMessages.getString(PKG, "DatabaseDialog.Testing.Disabled.description", message));
      mb.open();
    }
  }

  /**
   * Helper method to hide URL information from connection test messages
   *
   * @param message The original message
   * @param databaseMeta The database metadata
   * @param variables The variables
   * @return The message with URL information hidden
   */
  private static String hideUrlInMessage(
      String message, DatabaseMeta databaseMeta, IVariables variables) {
    if (message == null) {
      return message;
    }

    try {
      // Get the actual URL to replace it
      String url = databaseMeta.getURL(variables);
      if (url != null && !url.isEmpty()) {
        // Replace the full URL with a masked version
        String maskedUrl = BaseMessages.getString(PKG, CONST_DATABASE_DIALOG_URL_HIDDEN);
        message = message.replace(url, maskedUrl);
      }

      // Also hide any manual URL if present
      String manualUrl = databaseMeta.getManualUrl();
      if (manualUrl != null && !manualUrl.isEmpty()) {
        String resolvedManualUrl = variables.resolve(manualUrl);
        message =
            message.replace(
                resolvedManualUrl, BaseMessages.getString(PKG, CONST_DATABASE_DIALOG_URL_HIDDEN));
        message =
            message.replace(
                manualUrl, BaseMessages.getString(PKG, CONST_DATABASE_DIALOG_URL_HIDDEN));
      }

    } catch (Exception e) {
      // If there's any issue getting the URL, just return the original message
      // We don't want to break the test connection functionality
    }

    return message;
  }

  private String[] getConnectionTypes() {
    PluginRegistry registry = PluginRegistry.getInstance();
    List<IPlugin> plugins = registry.getPlugins(DatabasePluginType.class);
    String[] types = new String[plugins.size()];
    for (int i = 0; i < types.length; i++) {
      types[i] = plugins.get(i).getName();
    }
    Arrays.sort(types, String.CASE_INSENSITIVE_ORDER);
    return types;
  }

  @Override
  public Button[] createButtonsForButtonBar(Composite parent) {
    Button wGenerateVariables = new Button(parent, SWT.PUSH);
    wGenerateVariables.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.button.GenerateVariables"));
    wGenerateVariables.addListener(SWT.Selection, e -> generateVariables());

    Button wExplore = new Button(parent, SWT.PUSH);
    wExplore.setText(BaseMessages.getString(PKG, "DatabaseDialog.button.Explore"));
    wExplore.addListener(SWT.Selection, e -> explore());

    Button wOpenInDatabase = new Button(parent, SWT.PUSH);
    wOpenInDatabase.setText(BaseMessages.getString(PKG, "DatabaseDialog.button.OpenInDatabase"));
    wOpenInDatabase.setToolTipText(
        BaseMessages.getString(PKG, "DatabaseDialog.button.OpenInDatabase.Tooltip"));
    wOpenInDatabase.addListener(SWT.Selection, e -> openInDatabase());

    Button wTest = new Button(parent, SWT.PUSH);
    wTest.setText(BaseMessages.getString(PKG, "System.Button.Test"));
    wTest.addListener(SWT.Selection, e -> test());

    return new Button[] {wGenerateVariables, wExplore, wOpenInDatabase, wTest};
  }

  /**
   * Propose connection-scoped environment variables (for example {@code EDW_HOSTNAME}), optionally
   * write them to a described-variables JSON config file for DTAP environments, and replace the
   * editor fields with {@code ${…}} expressions.
   */
  private void generateVariables() {
    String connectionName = wName.getText();
    if (StringUtils.isBlank(connectionName)) {
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_ERROR);
      box.setText(
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.NameRequired.Title"));
      box.setMessage(
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.NameRequired.Message"));
      box.open();
      return;
    }

    DatabaseMeta meta = getMetadata();
    getWidgetsContent(meta);

    boolean includeUsername =
        wUsername != null && !excludedElementIds.contains(BaseDatabaseMeta.ELEMENT_ID_USERNAME);
    boolean includePassword =
        wPassword != null && !excludedElementIds.contains(BaseDatabaseMeta.ELEMENT_ID_PASSWORD);

    Map<String, String> descriptions = new LinkedHashMap<>();
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_HOSTNAME,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Hostname", connectionName));
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_PORT,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Port", connectionName));
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_DATABASE,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Database", connectionName));
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_USERNAME,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Username", connectionName));
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_PASSWORD,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Password", connectionName));
    descriptions.put(
        DatabaseConnectionVariablesHelper.SUFFIX_URL,
        BaseMessages.getString(
            PKG, "DatabaseDialog.GenerateVariables.Description.Url", connectionName));

    List<DescribedVariable> proposed =
        DatabaseConnectionVariablesHelper.buildProposedVariables(
            connectionName,
            meta.getHostname(),
            meta.getPort(),
            meta.getDatabaseName(),
            meta.getUsername(),
            meta.getPassword(),
            meta.getManualUrl(),
            includeUsername,
            includePassword,
            descriptions);

    if (proposed.isEmpty()) {
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_ERROR);
      box.setText(
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.NameRequired.Title"));
      box.setMessage(
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.NameRequired.Message"));
      box.open();
      return;
    }

    HopDescribedVariablesDialog variablesDialog =
        new HopDescribedVariablesDialog(
            getShell(),
            BaseMessages.getString(
                PKG, "DatabaseDialog.GenerateVariables.DialogMessage", connectionName),
            proposed,
            null);
    List<DescribedVariable> confirmed = variablesDialog.open();
    if (confirmed == null) {
      return;
    }

    // Optional: create or update a described-variables JSON file for DTAP / deployment use.
    // Values may be left empty in the dialog to produce a VCS template; environment-specific
    // copies are typically deployed per stage and not auto-registered on a lifecycle environment.
    MessageBox createConfigBox = new MessageBox(getShell(), SWT.YES | SWT.NO | SWT.ICON_QUESTION);
    createConfigBox.setText(
        BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.CreateConfig.Title"));
    createConfigBox.setMessage(
        BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.CreateConfig.Message"));
    if (createConfigBox.open() == SWT.YES) {
      saveVariablesToConfigFile(confirmed, connectionName);
    }

    applyVariableExpressionsToEditor(meta, confirmed);
    setWidgetsContent();
    setChanged();
    MetadataPerspective.getInstance().updateEditor(this);
  }

  private void saveVariablesToConfigFile(List<DescribedVariable> variables, String connectionName) {
    try {
      String prefix =
          DatabaseConnectionVariablesHelper.sanitizeConnectionNamePrefix(connectionName);
      String defaultName = DatabaseConnectionVariablesHelper.defaultConfigFilename(prefix);

      FileObject startFile;
      String projectHome = manager.getVariables().resolve(Const.VAR_PROJECT_HOME);
      if (StringUtils.isNotEmpty(projectHome)
          && !Const.VAR_PROJECT_HOME.equals(projectHome)
          && HopVfs.fileExists(projectHome)) {
        startFile = HopVfs.getFileObject(projectHome + Const.FILE_SEPARATOR + defaultName);
      } else {
        startFile = HopVfs.getFileObject(defaultName);
      }

      String configFilename =
          BaseDialog.presentFileDialog(
              true,
              getShell(),
              null,
              manager.getVariables(),
              startFile,
              new String[] {"*.json", "*"},
              new String[] {
                BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.FileFilter.Json"),
                BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.FileFilter.All")
              },
              true);
      if (StringUtils.isEmpty(configFilename)) {
        return;
      }

      // Resolve variables (e.g. ${PROJECT_HOME}) before VFS read/write
      String realConfigFilename = manager.getVariables().resolve(configFilename);

      DescribedVariablesConfigFile configFile =
          new DescribedVariablesConfigFile(realConfigFilename);
      if (HopVfs.fileExists(realConfigFilename)) {
        configFile.readFromFile();
      }
      for (DescribedVariable variable : variables) {
        if (variable != null && StringUtils.isNotBlank(variable.getName())) {
          configFile.setDescribedVariable(variable);
        }
      }
      configFile.saveToFile();

      MessageBox done = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
      done.setText(
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.ConfigSaved.Title"));
      done.setMessage(
          BaseMessages.getString(
              PKG, "DatabaseDialog.GenerateVariables.ConfigSaved.Message", realConfigFilename));
      done.open();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.ConfigError.Title"),
          BaseMessages.getString(PKG, "DatabaseDialog.GenerateVariables.ConfigError.Message"),
          e);
    }
  }

  private void applyVariableExpressionsToEditor(
      DatabaseMeta meta, List<DescribedVariable> variables) {
    Map<String, String> namesBySuffix =
        DatabaseConnectionVariablesHelper.findVariableNamesBySuffix(variables);

    String hostnameVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_HOSTNAME);
    if (hostnameVar != null) {
      meta.setHostname(DatabaseConnectionVariablesHelper.expressionFor(hostnameVar));
    }
    String portVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_PORT);
    if (portVar != null) {
      meta.setPort(DatabaseConnectionVariablesHelper.expressionFor(portVar));
    }
    String databaseVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_DATABASE);
    if (databaseVar != null) {
      meta.setDBName(DatabaseConnectionVariablesHelper.expressionFor(databaseVar));
    }
    String usernameVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_USERNAME);
    if (usernameVar != null) {
      meta.setUsername(DatabaseConnectionVariablesHelper.expressionFor(usernameVar));
    }
    String passwordVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_PASSWORD);
    if (passwordVar != null) {
      meta.setPassword(DatabaseConnectionVariablesHelper.expressionFor(passwordVar));
    }
    String urlVar = namesBySuffix.get(DatabaseConnectionVariablesHelper.SUFFIX_URL);
    if (urlVar != null) {
      meta.setManualUrl(DatabaseConnectionVariablesHelper.expressionFor(urlVar));
    }
  }

  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }
}
