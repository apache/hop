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

package org.apache.hop.projects.environment;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.AttributesContext;
import org.apache.hop.core.Const;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.i18n.RegionalSettingsPreview;
import org.apache.hop.projects.config.ProjectsConfig;
import org.apache.hop.projects.config.ProjectsConfigSingleton;
import org.apache.hop.projects.project.ProjectConfig;
import org.apache.hop.projects.util.Defaults;
import org.apache.hop.projects.util.PathVariableReplacer;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.AttributesDialogExtension;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.HopDescribedVariablesDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.WindowProperty;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.ComboFilterPopup;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.ui.util.HelpUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.events.ModifyEvent;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Dialog;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;

public class LifecycleEnvironmentDialog extends Dialog {
  private static final Class<?> PKG = LifecycleEnvironmentDialog.class;
  private static final String CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_JS =
      "LifecycleEnvironmentDialog.ImportVariables.FileFilter.Json";
  private static final String CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_AL =
      "LifecycleEnvironmentDialog.ImportVariables.FileFilter.All";
  private static final String CONST_JSON = "*.json";
  public static final String CONST_ERROR = "Error";

  /** Preferred width of the tab folder, before zoom. */
  private static final int DIALOG_WIDTH = 800;

  private static final int COL_FILENAME = 1;
  private static final int COL_DESCRIPTION = 2;

  /** Resolved path last read into this row, so leaving the filename cell does not reload it. */
  private static final String DATA_RESOLVED_FILENAME = "resolvedConfigFilename";

  private final LifecycleEnvironment environment;

  private String returnValue;

  private Shell shell;
  private final PropsUi props;

  private TextVar wName;
  private Combo wPurpose;
  private Combo wProject;
  private Text wCanvasText;
  private Combo wFormatLocale;
  private Combo wTimeZone;
  private Label wNumberPreview;
  private Label wDatePreview;
  private Label wTimeZonePreview;
  private List<Locale> localeList;
  private TableView wConfigFiles;

  private TextVar wAddFilename;
  private TextVar wAddWildcard;
  private TextVar wAddExcludeWildcard;
  private Button wAddIncludeSubfolders;

  private final IVariables variables;
  private Button wbEdit;
  private Button wbImportVariables;

  private final String originalName;

  private boolean needingEnvironmentRefresh;

  private AttributesDialogExtension dialogExtension;

  /** Last name we auto-suggested (for detecting when the user edits away from it). */
  private String lastSuggestedName;

  /** When true, project/purpose changes rewrite the name field (new environments only). */
  private boolean nameAutoManaged;

  private boolean updatingSuggestedName;

  /** Skip environment-refresh flags while widgets are populated from the environment. */
  private boolean loadingData;

  /** Localized purpose label → fixed English suffix (for new-environment name suggestion). */
  private Map<String, String> knownPurposeSuffixes;

  /**
   * Resolved configuration-file path → last read, so a description edit does not re-read the file.
   */
  private final Map<String, EnvironmentConfigFileSummary> configFileSummaries = new HashMap<>();

  public LifecycleEnvironmentDialog(
      Shell parent, LifecycleEnvironment environment, IVariables variables) {
    super(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);

    this.environment = environment;
    this.variables = variables;

    this.originalName = environment.getName();

    props = PropsUi.getInstance();

    needingEnvironmentRefresh = false;
    lastSuggestedName = null;
    nameAutoManaged = StringUtils.isEmpty(originalName);
    updatingSuggestedName = false;
  }

  public String open() {

    Shell parent = getParent();

    shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);
    shell.setImage(
        GuiResource.getInstance()
            .getImage(
                "environment.svg",
                PKG.getClassLoader(),
                ConstUi.SMALL_ICON_SIZE,
                ConstUi.SMALL_ICON_SIZE));
    PropsUi.setLook(shell);

    int margin = PropsUi.getMargin() + 2;

    FormLayout formLayout = new FormLayout();
    formLayout.marginWidth = PropsUi.getFormMargin();
    formLayout.marginHeight = PropsUi.getFormMargin();

    shell.setLayout(formLayout);
    shell.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Shell.Name"));

    // Buttons go at the bottom of the dialog
    //
    Button wOK = new Button(shell, SWT.PUSH);
    wOK.setText(BaseMessages.getString(PKG, "System.Button.OK"));
    wOK.addListener(SWT.Selection, event -> ok());
    Button wCancel = new Button(shell, SWT.PUSH);
    wCancel.setText(BaseMessages.getString(PKG, "System.Button.Cancel"));
    wCancel.addListener(SWT.Selection, event -> cancel());
    BaseTransformDialog.positionBottomButtons(shell, new Button[] {wOK, wCancel}, margin * 3, null);
    HelpUtils.createHelpButton(shell, Const.getDocUrl(Defaults.DOCUMENTATION_URI));

    CTabFolder wTabFolder = new CTabFolder(shell, SWT.BORDER);
    PropsUi.setLook(wTabFolder);
    FormData fdTabs = new FormData();
    fdTabs.left = new FormAttachment(0, 0);
    fdTabs.top = new FormAttachment(0, 0);
    fdTabs.right = new FormAttachment(100, 0);
    fdTabs.bottom = new FormAttachment(wOK, -margin * 2);
    // Without a preferred width, wrapping help texts (Regional and plugin tabs) ask for their
    // whole text on one line and the dialog opens as wide as the screen.
    fdTabs.width = (int) (DIALOG_WIDTH * props.getZoomFactor());
    wTabFolder.setLayoutData(fdTabs);

    createGeneralTab(wTabFolder, margin);
    createConfigurationFilesTab(wTabFolder, margin);
    createRegionalTab(wTabFolder, margin);

    // Optional plugins (marketplace, resource checks, …) contribute extra tabs
    AttributesContext attributesContext = new AttributesContext(environment);
    attributesContext.setProjectName(environment.getProjectName());
    attributesContext.setEnvironmentName(environment.getName());
    attributesContext.setPurpose(environment.getPurpose());
    // Tabs resolve project relative paths against this; without it they fall back to the Hop
    // install directory (issue #8012).
    attributesContext.setProjectHome(projectHomeOf(environment.getProjectName()));
    if (environment.getConfigurationFiles() != null) {
      attributesContext.setConfigurationFiles(new ArrayList<>(environment.getConfigurationFiles()));
    }
    dialogExtension =
        new AttributesDialogExtension(shell, wTabFolder, variables, attributesContext);
    try {
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.UI,
          variables,
          HopExtensionPoint.HopGuiLifecycleEnvironmentDialogTabs.id,
          dialogExtension);
    } catch (Exception e) {
      new ErrorDialog(shell, CONST_ERROR, "Error loading optional environment dialog tabs", e);
    }

    wTabFolder.setSelection(0);

    getData();
    if (dialogExtension != null) {
      dialogExtension.runLoadCallbacks();
    }

    wName.setFocus();

    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());

    return returnValue;
  }

  private void createGeneralTab(CTabFolder folder, int margin) {
    CTabItem tab = new CTabItem(folder, SWT.NONE);
    tab.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Tab.General"));
    Composite comp = new Composite(folder, SWT.NONE);
    PropsUi.setLook(comp);
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    comp.setLayout(layout);
    tab.setControl(comp);

    int middle = props.getMiddlePct();

    Label wlName = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlName);
    wlName.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.EnvironmentName"));
    FormData fdlName = new FormData();
    fdlName.left = new FormAttachment(0, 0);
    fdlName.right = new FormAttachment(middle, 0);
    fdlName.top = new FormAttachment(0, margin);
    wlName.setLayoutData(fdlName);
    wName =
        new TextVar(variables, comp, SWT.SINGLE | SWT.BORDER | SWT.LEFT)
            .asNameField(NamingSchemeTypes.HOP_METADATA);
    PropsUi.setLook(wName);
    FormData fdName = new FormData();
    fdName.left = new FormAttachment(middle, margin);
    fdName.right = new FormAttachment(100, 0);
    fdName.top = new FormAttachment(wlName, 0, SWT.CENTER);
    wName.setLayoutData(fdName);
    wName.addListener(SWT.Modify, e -> onNameModified());

    Label wlPurpose = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlPurpose);
    wlPurpose.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.EnvironmentPurpose"));
    FormData fdlPurpose = new FormData();
    fdlPurpose.left = new FormAttachment(0, 0);
    fdlPurpose.right = new FormAttachment(middle, 0);
    fdlPurpose.top = new FormAttachment(wName, margin);
    wlPurpose.setLayoutData(fdlPurpose);
    wPurpose = new Combo(comp, SWT.SINGLE | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wPurpose);
    FormData fdPurpose = new FormData();
    fdPurpose.left = new FormAttachment(middle, margin);
    fdPurpose.right = new FormAttachment(100, 0);
    fdPurpose.top = new FormAttachment(wlPurpose, 0, SWT.CENTER);
    wPurpose.setLayoutData(fdPurpose);
    wPurpose.addListener(
        SWT.Modify,
        e -> {
          needingEnvironmentRefresh = true;
          updateSuggestedName();
        });

    Label wlProject = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlProject);
    wlProject.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.ReferencedProject"));
    FormData fdlProject = new FormData();
    fdlProject.left = new FormAttachment(0, 0);
    fdlProject.right = new FormAttachment(middle, 0);
    fdlProject.top = new FormAttachment(wPurpose, margin);
    wlProject.setLayoutData(fdlProject);
    wProject = new Combo(comp, SWT.SINGLE | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wProject);
    FormData fdProject = new FormData();
    fdProject.left = new FormAttachment(middle, margin);
    fdProject.right = new FormAttachment(100, 0);
    fdProject.top = new FormAttachment(wlProject, 0, SWT.CENTER);
    wProject.setLayoutData(fdProject);
    wProject.addListener(
        SWT.Modify,
        e -> {
          needingEnvironmentRefresh = true;
          updateSuggestedName();
        });

    Label wlCanvasText = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlCanvasText);
    wlCanvasText.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.CanvasText"));
    FormData fdlCanvasText = new FormData();
    fdlCanvasText.left = new FormAttachment(0, 0);
    fdlCanvasText.right = new FormAttachment(middle, 0);
    fdlCanvasText.top = new FormAttachment(wProject, margin);
    wlCanvasText.setLayoutData(fdlCanvasText);
    wCanvasText = new Text(comp, SWT.SINGLE | SWT.BORDER | SWT.LEFT);
    PropsUi.setLook(wCanvasText);
    wCanvasText.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ToolTip.CanvasText"));
    FormData fdCanvasText = new FormData();
    fdCanvasText.left = new FormAttachment(middle, margin);
    fdCanvasText.right = new FormAttachment(100, 0);
    fdCanvasText.top = new FormAttachment(wlCanvasText, 0, SWT.CENTER);
    wCanvasText.setLayoutData(fdCanvasText);
  }

  private void createRegionalTab(CTabFolder folder, int margin) {
    CTabItem tab = new CTabItem(folder, SWT.NONE);
    tab.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Tab.Regional"));
    Composite comp = new Composite(folder, SWT.NONE);
    PropsUi.setLook(comp);
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    comp.setLayout(layout);
    tab.setControl(comp);

    int middle = props.getMiddlePct();

    Label wlHelp = new Label(comp, SWT.LEFT | SWT.WRAP);
    PropsUi.setLook(wlHelp);
    wlHelp.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Regional.Help"));
    FormData fdlHelp = new FormData();
    fdlHelp.left = new FormAttachment(0, 0);
    fdlHelp.right = new FormAttachment(100, 0);
    fdlHelp.top = new FormAttachment(0, margin);
    wlHelp.setLayoutData(fdlHelp);

    Label wlFormatLocale = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlFormatLocale);
    wlFormatLocale.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.FormatLocale"));
    FormData fdlFormatLocale = new FormData();
    fdlFormatLocale.left = new FormAttachment(0, 0);
    fdlFormatLocale.right = new FormAttachment(middle, 0);
    fdlFormatLocale.top = new FormAttachment(wlHelp, margin * 2);
    wlFormatLocale.setLayoutData(fdlFormatLocale);

    localeList = buildLocaleList();
    wFormatLocale = new Combo(comp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wFormatLocale);
    wFormatLocale.setItems(localeComboItems());
    wFormatLocale.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ToolTip.FormatLocale"));
    FormData fdFormatLocale = new FormData();
    fdFormatLocale.left = new FormAttachment(middle, margin);
    fdFormatLocale.right = new FormAttachment(100, 0);
    fdFormatLocale.top = new FormAttachment(wlFormatLocale, 0, SWT.CENTER);
    wFormatLocale.setLayoutData(fdFormatLocale);
    ComboFilterPopup.attach(wFormatLocale, () -> Arrays.asList(wFormatLocale.getItems()), null);
    wFormatLocale.addListener(SWT.Modify, this::onRegionalChanged);

    Label wlTimeZone = new Label(comp, SWT.RIGHT);
    PropsUi.setLook(wlTimeZone);
    wlTimeZone.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Label.TimeZone"));
    FormData fdlTimeZone = new FormData();
    fdlTimeZone.left = new FormAttachment(0, 0);
    fdlTimeZone.right = new FormAttachment(middle, 0);
    fdlTimeZone.top = new FormAttachment(wFormatLocale, margin);
    wlTimeZone.setLayoutData(fdlTimeZone);

    wTimeZone = new Combo(comp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wTimeZone);
    wTimeZone.setItems(timeZoneComboItems());
    wTimeZone.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ToolTip.TimeZone"));
    FormData fdTimeZone = new FormData();
    fdTimeZone.left = new FormAttachment(middle, margin);
    fdTimeZone.right = new FormAttachment(100, 0);
    fdTimeZone.top = new FormAttachment(wlTimeZone, 0, SWT.CENTER);
    wTimeZone.setLayoutData(fdTimeZone);
    ComboFilterPopup.attach(wTimeZone, () -> Arrays.asList(wTimeZone.getItems()), null);
    wTimeZone.addListener(SWT.Modify, this::onRegionalChanged);

    Group preview = new Group(comp, SWT.SHADOW_NONE);
    PropsUi.setLook(preview);
    preview.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Regional.Preview"));
    FormLayout previewLayout = new FormLayout();
    previewLayout.marginWidth = PropsUi.getFormMargin();
    previewLayout.marginHeight = PropsUi.getFormMargin();
    preview.setLayout(previewLayout);
    FormData fdPreview = new FormData();
    fdPreview.left = new FormAttachment(0, 0);
    fdPreview.right = new FormAttachment(100, 0);
    fdPreview.top = new FormAttachment(wTimeZone, margin * 2);
    preview.setLayoutData(fdPreview);

    wNumberPreview =
        createPreviewRow(
            preview, "LifecycleEnvironmentDialog.Regional.Preview.Number", null, margin);
    wDatePreview =
        createPreviewRow(
            preview, "LifecycleEnvironmentDialog.Regional.Preview.Date", wNumberPreview, margin);
    wTimeZonePreview =
        createPreviewRow(
            preview, "LifecycleEnvironmentDialog.Regional.Preview.TimeZone", wDatePreview, margin);
  }

  private List<Locale> buildLocaleList() {
    return Arrays.stream(Locale.getAvailableLocales())
        .filter(l -> !l.getCountry().isEmpty())
        .filter(l -> l.getVariant().isEmpty() && l.getScript().isEmpty())
        .sorted(Comparator.comparing(Locale::getDisplayName))
        .toList();
  }

  private String inheritLabel() {
    return BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Regional.Inherit");
  }

  private String[] localeComboItems() {
    String[] items = new String[localeList.size() + 1];
    items[0] = inheritLabel();
    for (int i = 0; i < localeList.size(); i++) {
      items[i + 1] = localeList.get(i).getDisplayName();
    }
    return items;
  }

  /**
   * The IANA zone ids, which is exactly what {@link EnvironmentRegionalSettings} accepts. {@code
   * TimeZone.getAvailableIDs()} would also offer the legacy short ids (EST, PST, IST, ...) that are
   * then rejected when the environment is enabled.
   */
  private String[] timeZoneComboItems() {
    List<String> items = new ArrayList<>();
    items.add(inheritLabel());
    items.addAll(ZoneId.getAvailableZoneIds().stream().sorted().toList());
    return items.toArray(new String[0]);
  }

  private void onRegionalChanged(Event event) {
    if (!loadingData) {
      needingEnvironmentRefresh = true;
    }
    refreshRegionalPreview();
  }

  private void refreshRegionalPreview() {
    if (wNumberPreview == null || wNumberPreview.isDisposed()) {
      return;
    }
    Locale locale = selectedFormatLocale();
    if (locale == null) {
      locale = Locale.getDefault(Locale.Category.FORMAT);
    }
    RegionalSettingsPreview preview = RegionalSettingsPreview.of(locale);
    wNumberPreview.setText(preview.getNumber());
    wDatePreview.setText(preview.getLongDate());

    String timeZoneId = selectedTimeZoneId();
    TimeZone timeZone =
        timeZoneId == null ? TimeZone.getDefault() : TimeZone.getTimeZone(timeZoneId);
    wTimeZonePreview.setText(timeZone.getID() + " (" + timeZone.getDisplayName() + ")");
  }

  /**
   * The locale picked from the list, or typed as a code such as {@code nl_BE}. Null for Inherit, an
   * empty field, or text that resolves to no available locale; {@link #isFormatLocaleValid()} tells
   * the last case apart.
   */
  private Locale selectedFormatLocale() {
    String text = wFormatLocale.getText().trim();
    if (StringUtils.isEmpty(text) || inheritLabel().equals(text)) {
      return null;
    }
    int index = wFormatLocale.indexOf(text);
    if (index > 0) {
      return localeList.get(index - 1);
    }
    Locale typed = EnvUtil.createLocale(text);
    if (typed != null && Arrays.asList(Locale.getAvailableLocales()).contains(typed)) {
      return typed;
    }
    return null;
  }

  private boolean isFormatLocaleValid() {
    String text = wFormatLocale.getText().trim();
    return StringUtils.isEmpty(text)
        || inheritLabel().equals(text)
        || selectedFormatLocale() != null;
  }

  private String selectedTimeZoneId() {
    String text = wTimeZone.getText();
    if (StringUtils.isEmpty(text) || inheritLabel().equals(text)) {
      return null;
    }
    return text;
  }

  private Label createPreviewRow(Group group, String labelKey, Control lastControl, int margin) {
    Label caption = new Label(group, SWT.RIGHT);
    PropsUi.setLook(caption);
    caption.setText(BaseMessages.getString(PKG, labelKey));
    FormData fdCaption = new FormData();
    fdCaption.left = new FormAttachment(0, 0);
    fdCaption.right = new FormAttachment(PropsUi.getInstance().getMiddlePct(), -margin);
    if (lastControl != null) {
      fdCaption.top = new FormAttachment(lastControl, margin);
    } else {
      fdCaption.top = new FormAttachment(0, margin);
    }
    caption.setLayoutData(fdCaption);

    Label value = new Label(group, SWT.LEFT);
    PropsUi.setLook(value);
    FormData fdValue = new FormData();
    fdValue.left = new FormAttachment(PropsUi.getInstance().getMiddlePct(), 0);
    fdValue.right = new FormAttachment(100, 0);
    fdValue.top = new FormAttachment(caption, 0, SWT.CENTER);
    value.setLayoutData(fdValue);
    return value;
  }

  private void createConfigurationFilesTab(CTabFolder folder, int margin) {
    CTabItem tab = new CTabItem(folder, SWT.NONE);
    tab.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Tab.ConfigurationFiles"));
    Composite comp = new Composite(folder, SWT.NONE);
    PropsUi.setLook(comp);
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    comp.setLayout(layout);
    tab.setControl(comp);

    Group wAddGroup = createAddFilesGroup(comp, margin);

    Label wlConfigFiles = new Label(comp, SWT.LEFT);
    PropsUi.setLook(wlConfigFiles);
    wlConfigFiles.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Group.Label.ConfigurationFiles"));
    FormData fdlConfigFiles = new FormData();
    fdlConfigFiles.left = new FormAttachment(0, 0);
    fdlConfigFiles.right = new FormAttachment(100, 0);
    fdlConfigFiles.top = new FormAttachment(wAddGroup, margin);
    wlConfigFiles.setLayoutData(fdlConfigFiles);

    wbImportVariables = new Button(comp, SWT.PUSH);
    PropsUi.setLook(wbImportVariables);
    wbImportVariables.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Button.ImportVariables"));
    FormData fdImportVariables = new FormData();
    fdImportVariables.right = new FormAttachment(100, 0);
    fdImportVariables.top = new FormAttachment(wlConfigFiles, margin);
    wbImportVariables.setLayoutData(fdImportVariables);
    wbImportVariables.addListener(SWT.Selection, this::importVariables);

    Button wbSelect = new Button(comp, SWT.PUSH);
    PropsUi.setLook(wbSelect);
    wbSelect.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Button.Select"));
    wbSelect.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Button.Select.Tooltip"));
    FormData fdAdd = new FormData();
    fdAdd.left = new FormAttachment(wbImportVariables, 0, SWT.LEFT);
    fdAdd.right = new FormAttachment(100, 0);
    fdAdd.top = new FormAttachment(wbImportVariables, margin);
    wbSelect.setLayoutData(fdAdd);
    wbSelect.addListener(SWT.Selection, this::addConfigFile);

    ColumnInfo filenameColumn =
        new ColumnInfo(
            BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.DetailTable.Label.Filename"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false,
            false);
    filenameColumn.setUsingVariables(true);
    filenameColumn.setNamingSchemeType(NamingSchemeTypes.FILE);
    ColumnInfo descriptionColumn =
        new ColumnInfo(
            BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.DetailTable.Label.Description"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false,
            false);
    descriptionColumn.setToolTip(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.DetailTable.ToolTip.Description"));
    ColumnInfo[] columnInfo = {filenameColumn, descriptionColumn};

    wConfigFiles =
        new TableView(
            variables,
            comp,
            SWT.SINGLE | SWT.BORDER,
            columnInfo,
            Math.max(environment.getConfigurationFiles().size(), 1),
            null,
            props);
    PropsUi.setLook(wConfigFiles);
    wConfigFiles.setContentListener(this::onConfigFileCellChanged);
    // SWT 3.134 has no TableItem.setToolTipText. The table tooltip is set from the row under the
    // pointer. Clearing it first is what makes GTK replace the previous row's text.
    wConfigFiles.table.addListener(SWT.MouseHover, this::onConfigFileHover);
    FormData fdConfigFiles = new FormData();
    fdConfigFiles.left = new FormAttachment(0, 0);
    fdConfigFiles.right = new FormAttachment(wbImportVariables, -2 * margin);
    fdConfigFiles.top = new FormAttachment(wlConfigFiles, margin);
    fdConfigFiles.bottom = new FormAttachment(100, 0);
    wConfigFiles.setLayoutData(fdConfigFiles);
    wConfigFiles.table.addListener(SWT.Selection, this::setButtonStates);

    Button wbNew = new Button(comp, SWT.PUSH);
    PropsUi.setLook(wbNew);
    wbNew.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Button.New"));
    FormData fdNew = new FormData();
    fdNew.left = new FormAttachment(wConfigFiles, 2 * margin);
    fdNew.right = new FormAttachment(100, 0);
    fdNew.top = new FormAttachment(wbSelect, margin);
    wbNew.setLayoutData(fdNew);
    wbNew.addListener(SWT.Selection, this::newConfigFile);

    wbEdit = new Button(comp, SWT.PUSH);
    PropsUi.setLook(wbEdit);
    wbEdit.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Button.Edit"));
    FormData fdEdit = new FormData();
    fdEdit.left = new FormAttachment(wConfigFiles, 2 * margin);
    fdEdit.right = new FormAttachment(100, 0);
    fdEdit.top = new FormAttachment(wbNew, margin);
    wbEdit.setLayoutData(fdEdit);
    wbEdit.addListener(SWT.Selection, this::editConfigFile);
  }

  private void editConfigFile(Event event) {
    try {

      int index = wConfigFiles.getSelectionIndex();
      if (index < 0) {
        return;
      }
      String configFilename = wConfigFiles.getItem(index, COL_FILENAME);
      if (StringUtils.isEmpty(configFilename)) {
        return;
      }
      String realConfigFilename = variables.resolve(configFilename);
      String cellDescription = wConfigFiles.getItem(index, COL_DESCRIPTION);

      DescribedVariablesConfigFile variablesConfigFile =
          new DescribedVariablesConfigFile(realConfigFilename);

      FileObject file = HopVfs.getFileObject(realConfigFilename);
      if (!file.exists()) {
        MessageBox box = new MessageBox(shell, SWT.YES | SWT.NO | SWT.ICON_QUESTION);
        box.setText("Create file?");
        box.setMessage("This configuration file doesn't exist.  Do you want to create it?");
        int answer = box.open();
        if ((answer & SWT.NO) != 0) {
          return;
        }
      } else {
        variablesConfigFile.readFromFile();
      }
      // An unsaved description in the table has to win over the file, or Edit would drop it.
      if (!sameDescription(variablesConfigFile.getDescription(), cellDescription)) {
        variablesConfigFile.setDescription(cellDescription);
      }

      boolean changed = HopGui.editConfigFile(shell, realConfigFilename, variablesConfigFile, null);
      if (changed) {
        needingEnvironmentRefresh = true;
        loadConfigFileIntoRow(wConfigFiles.table.getItem(index));
      }

    } catch (Exception e) {
      new ErrorDialog(shell, CONST_ERROR, "Error editing configuration file", e);
    }
  }

  private Group createAddFilesGroup(Composite parent, int margin) {
    int middle = props.getMiddlePct();

    Group group = new Group(parent, SWT.SHADOW_NONE);
    PropsUi.setLook(group);
    group.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Group"));
    FormLayout groupLayout = new FormLayout();
    groupLayout.marginWidth = PropsUi.getFormMargin();
    groupLayout.marginHeight = PropsUi.getFormMargin();
    group.setLayout(groupLayout);
    FormData fdGroup = new FormData();
    fdGroup.left = new FormAttachment(0, 0);
    fdGroup.right = new FormAttachment(100, 0);
    fdGroup.top = new FormAttachment(0, 0);
    group.setLayoutData(fdGroup);

    Button wBrowse = new Button(group, SWT.PUSH);
    PropsUi.setLook(wBrowse);
    wBrowse.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    wBrowse.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Browse.Tooltip"));
    FormData fdBrowse = new FormData();
    fdBrowse.right = new FormAttachment(100, 0);
    fdBrowse.top = new FormAttachment(0, margin);
    wBrowse.setLayoutData(fdBrowse);
    wBrowse.addListener(SWT.Selection, this::browseConfigFileOrDirectory);

    Button wAdd = new Button(group, SWT.PUSH);
    PropsUi.setLook(wAdd);
    wAdd.setText(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Button.Add"));
    wAdd.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Button.Add.Tooltip"));
    FormData fdAdd = new FormData();
    fdAdd.right = new FormAttachment(wBrowse, -margin);
    fdAdd.top = new FormAttachment(wBrowse, 0, SWT.CENTER);
    wAdd.setLayoutData(fdAdd);
    wAdd.addListener(SWT.Selection, this::addMatchingConfigFiles);

    Label wlFilename = new Label(group, SWT.RIGHT);
    PropsUi.setLook(wlFilename);
    wlFilename.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Filename.Label"));
    FormData fdlFilename = new FormData();
    fdlFilename.left = new FormAttachment(0, 0);
    fdlFilename.right = new FormAttachment(middle, -margin);
    fdlFilename.top = new FormAttachment(wBrowse, 0, SWT.CENTER);
    wlFilename.setLayoutData(fdlFilename);

    wAddFilename =
        new TextVar(variables, group, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .enableNamingSchemes(NamingSchemeTypes.FILE);
    PropsUi.setLook(wAddFilename);
    wAddFilename.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Filename.Tooltip"));
    FormData fdFilename = new FormData();
    fdFilename.left = new FormAttachment(middle, 0);
    fdFilename.right = new FormAttachment(wAdd, -margin);
    fdFilename.top = new FormAttachment(wlFilename, 0, SWT.CENTER);
    wAddFilename.setLayoutData(fdFilename);

    Label wlWildcard = new Label(group, SWT.RIGHT);
    PropsUi.setLook(wlWildcard);
    wlWildcard.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Wildcard.Label"));
    FormData fdlWildcard = new FormData();
    fdlWildcard.left = new FormAttachment(0, 0);
    fdlWildcard.right = new FormAttachment(middle, -margin);
    fdlWildcard.top = new FormAttachment(wAddFilename, margin);
    wlWildcard.setLayoutData(fdlWildcard);

    wAddWildcard = new TextVar(variables, group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wAddWildcard);
    wAddWildcard.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Wildcard.Tooltip"));
    FormData fdWildcard = new FormData();
    fdWildcard.left = new FormAttachment(middle, 0);
    fdWildcard.right = new FormAttachment(wAddFilename, 0, SWT.RIGHT);
    fdWildcard.top = new FormAttachment(wlWildcard, 0, SWT.CENTER);
    wAddWildcard.setLayoutData(fdWildcard);

    Label wlExcludeWildcard = new Label(group, SWT.RIGHT);
    PropsUi.setLook(wlExcludeWildcard);
    wlExcludeWildcard.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.ExcludeWildcard.Label"));
    FormData fdlExcludeWildcard = new FormData();
    fdlExcludeWildcard.left = new FormAttachment(0, 0);
    fdlExcludeWildcard.right = new FormAttachment(middle, -margin);
    fdlExcludeWildcard.top = new FormAttachment(wAddWildcard, margin);
    wlExcludeWildcard.setLayoutData(fdlExcludeWildcard);

    wAddExcludeWildcard = new TextVar(variables, group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wAddExcludeWildcard);
    wAddExcludeWildcard.setToolTipText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.ExcludeWildcard.Tooltip"));
    FormData fdExcludeWildcard = new FormData();
    fdExcludeWildcard.left = new FormAttachment(middle, 0);
    fdExcludeWildcard.right = new FormAttachment(wAddFilename, 0, SWT.RIGHT);
    fdExcludeWildcard.top = new FormAttachment(wlExcludeWildcard, 0, SWT.CENTER);
    wAddExcludeWildcard.setLayoutData(fdExcludeWildcard);

    wAddIncludeSubfolders = new Button(group, SWT.CHECK);
    PropsUi.setLook(wAddIncludeSubfolders);
    wAddIncludeSubfolders.setText(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.IncludeSubfolders.Label"));
    wAddIncludeSubfolders.setToolTipText(
        BaseMessages.getString(
            PKG, "LifecycleEnvironmentDialog.AddFiles.IncludeSubfolders.Tooltip"));
    FormData fdIncludeSubfolders = new FormData();
    fdIncludeSubfolders.left = new FormAttachment(middle, 0);
    fdIncludeSubfolders.top = new FormAttachment(wAddExcludeWildcard, margin);
    wAddIncludeSubfolders.setLayoutData(fdIncludeSubfolders);

    return group;
  }

  private void browseConfigFileOrDirectory(Event event) {
    boolean directory =
        StringUtils.isNotEmpty(wAddWildcard.getText())
            || StringUtils.isNotEmpty(wAddExcludeWildcard.getText())
            || wAddIncludeSubfolders.getSelection();
    if (directory) {
      BaseDialog.presentDirectoryDialog(shell, wAddFilename, variables);
      return;
    }
    BaseDialog.presentFileDialog(
        shell,
        wAddFilename,
        variables,
        new String[] {CONST_JSON, "*"},
        new String[] {
          BaseMessages.getString(
              PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_JS),
          BaseMessages.getString(
              PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_AL)
        },
        true);
  }

  private void addMatchingConfigFiles(Event event) {
    try {
      String location = wAddFilename.getText();
      if (StringUtils.isEmpty(location)) {
        showInformation(
            "LifecycleEnvironmentDialog.AddFiles.MissingLocation.Title",
            "LifecycleEnvironmentDialog.AddFiles.MissingLocation.Message");
        return;
      }
      List<String> matches =
          EnvironmentConfigFileSelector.resolve(
              variables,
              location,
              wAddWildcard.getText(),
              wAddExcludeWildcard.getText(),
              wAddIncludeSubfolders.getSelection());
      List<String> stored = new ArrayList<>();
      for (String match : matches) {
        stored.add(PathVariableReplacer.replacePathWithVariable(variables, match));
      }
      if (appendConfigFiles(stored) == 0) {
        showInformation(
            "LifecycleEnvironmentDialog.AddFiles.AlreadyListed.Title",
            "LifecycleEnvironmentDialog.AddFiles.AlreadyListed.Message");
        return;
      }
      wAddFilename.setText("");
      wAddWildcard.setText("");
      wAddExcludeWildcard.setText("");
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Error.Title"),
          BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.AddFiles.Error.Message"),
          e);
    }
  }

  private void addConfigFile(Event event) {
    String[] configFiles =
        BaseDialog.presentMultiFileDialog(
            shell,
            variables,
            new String[] {CONST_JSON, "*"},
            new String[] {
              BaseMessages.getString(
                  PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_JS),
              BaseMessages.getString(
                  PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_AL)
            },
            true);
    if (configFiles == null || configFiles.length == 0) {
      return;
    }
    if (appendConfigFiles(List.of(configFiles)) == 0) {
      showInformation(
          "LifecycleEnvironmentDialog.AddFiles.AlreadyListed.Title",
          "LifecycleEnvironmentDialog.AddFiles.AlreadyListed.Message");
    }
  }

  /** Adds paths that are not already listed and returns how many were added. */
  private int appendConfigFiles(List<String> filenames) {
    int added = 0;
    TableItem last = null;
    for (String filename : filenames) {
      if (StringUtils.isEmpty(filename) || isConfigFileListed(filename)) {
        continue;
      }
      TableItem item = new TableItem(wConfigFiles.table, SWT.NONE);
      item.setText(COL_FILENAME, filename);
      loadConfigFileIntoRow(item);
      last = item;
      added++;
    }
    if (added > 0) {
      wConfigFiles.removeEmptyRows();
      wConfigFiles.setRowNums();
      wConfigFiles.optWidth(true);
      if (last != null) {
        wConfigFiles.table.setSelection(last);
      }
      setButtonStates(null);
      needingEnvironmentRefresh = true;
    }
    return added;
  }

  private boolean isConfigFileListed(String filename) {
    String resolved = resolvedConfigFilename(filename);
    for (TableItem item : wConfigFiles.getNonEmptyItems()) {
      String existing = item.getText(COL_FILENAME);
      if (filename.equals(existing) || resolved.equals(resolvedConfigFilename(existing))) {
        return true;
      }
    }
    return false;
  }

  private String resolvedConfigFilename(String filename) {
    if (StringUtils.isEmpty(filename) || variables == null) {
      return Const.NVL(filename, "");
    }
    try {
      return HopVfs.getFilename(HopVfs.getFileObject(variables.resolve(filename), variables));
    } catch (Exception e) {
      return variables.resolve(filename);
    }
  }

  private void showInformation(String titleKey, String messageKey) {
    MessageBox box = new MessageBox(shell, SWT.OK | SWT.ICON_INFORMATION);
    box.setText(BaseMessages.getString(PKG, titleKey));
    box.setMessage(BaseMessages.getString(PKG, messageKey));
    box.open();
  }

  private void newConfigFile(Event event) {
    try {
      // What's the project folder?
      //
      String filename = "environment-conf.json";

      String projectName = wProject.getText();
      if (StringUtils.isNotEmpty(projectName)) {
        ProjectConfig projectConfig =
            ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
        if (projectConfig != null) {
          String environmentName = Const.NVL(wName.getText(), projectName);
          filename =
              projectConfig.getProjectHome()
                  + Const.FILE_SEPARATOR
                  + ".."
                  + Const.FILE_SEPARATOR
                  + environmentName
                  + "-config.json";
        }
      }
      FileObject fileObject = HopVfs.getFileObject(filename);

      String configFile =
          BaseDialog.presentFileDialog(
              true, // save dialog
              shell,
              null,
              variables,
              fileObject,
              new String[] {CONST_JSON, "*"},
              new String[] {"Config JSON files", "All files"},
              true);
      if (configFile != null) {
        TableItem item = new TableItem(wConfigFiles.table, SWT.NONE);
        item.setText(COL_FILENAME, configFile);
        loadConfigFileIntoRow(item);
        wConfigFiles.removeEmptyRows();
        wConfigFiles.setRowNums();
        wConfigFiles.optWidth(true);
        wConfigFiles.table.setSelection(item);
        needingEnvironmentRefresh = true;
      }
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          CONST_ERROR,
          "Error creating new environment configuration file",
          e);
    }
  }

  private void setButtonStates(Event event) {
    int index = wConfigFiles.getSelectionIndex();
    wbEdit.setEnabled(index >= 0);
    wbEdit.setGrayed(index < 0);
  }

  private void importVariables(Event event) {
    shell.setCursor(shell.getDisplay().getSystemCursor(SWT.CURSOR_WAIT));
    try {
      String projectName = wProject.getText();
      if (StringUtils.isEmpty(projectName)) {
        MessageBox box = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR);
        box.setText(
            BaseMessages.getString(
                PKG, "LifecycleEnvironmentDialog.ImportVariables.ProjectRequired.Title"));
        box.setMessage(
            BaseMessages.getString(
                PKG, "LifecycleEnvironmentDialog.ImportVariables.ProjectRequired.Message"));
        box.open();
        return;
      }

      ProjectConfig projectConfig =
          ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
      if (projectConfig == null) {
        throw new HopException(
            "Project '" + projectName + "' is not configured in Hop (projects config).");
      }

      List<String> configurationFiles = new ArrayList<>();
      for (TableItem item : wConfigFiles.getNonEmptyItems()) {
        String filename = item.getText(COL_FILENAME);
        if (StringUtils.isNotEmpty(filename)) {
          configurationFiles.add(filename);
        }
      }

      List<DescribedVariable> proposed =
          EnvironmentVariablesImportHelper.findMissingVariables(
              projectConfig, variables, configurationFiles, wName.getText());

      // Restore the pointer before modal dialogs so the user can interact normally.
      shell.setCursor(null);

      if (proposed.isEmpty()) {
        MessageBox box = new MessageBox(shell, SWT.OK | SWT.ICON_INFORMATION);
        box.setText(
            BaseMessages.getString(
                PKG, "LifecycleEnvironmentDialog.ImportVariables.NoneFound.Title"));
        box.setMessage(
            BaseMessages.getString(
                PKG, "LifecycleEnvironmentDialog.ImportVariables.NoneFound.Message"));
        box.open();
        return;
      }

      HopDescribedVariablesDialog variablesDialog =
          new HopDescribedVariablesDialog(
              shell,
              BaseMessages.getString(
                  PKG, "LifecycleEnvironmentDialog.ImportVariables.DialogMessage", projectName),
              proposed,
              null);
      List<DescribedVariable> confirmed = variablesDialog.open();
      if (confirmed == null) {
        return;
      }

      String configFilename = chooseConfigFileForImport(configurationFiles, projectName);
      if (StringUtils.isEmpty(configFilename)) {
        return;
      }

      shell.setCursor(shell.getDisplay().getSystemCursor(SWT.CURSOR_WAIT));
      String realConfigFilename = variables.resolve(configFilename);
      EnvironmentVariablesImportHelper.saveVariablesToConfigFile(realConfigFilename, confirmed);
      shell.setCursor(null);

      // Ensure the path is listed on the environment
      boolean alreadyListed = false;
      TableItem savedItem = null;
      for (TableItem item : wConfigFiles.getNonEmptyItems()) {
        if (configFilename.equals(item.getText(COL_FILENAME))
            || realConfigFilename.equals(variables.resolve(item.getText(COL_FILENAME)))) {
          alreadyListed = true;
          savedItem = item;
          break;
        }
      }
      if (!alreadyListed) {
        TableItem item = new TableItem(wConfigFiles.table, SWT.NONE);
        item.setText(COL_FILENAME, configFilename);
        savedItem = item;
        wConfigFiles.removeEmptyRows();
        wConfigFiles.setRowNums();
        wConfigFiles.optWidth(true);
        wConfigFiles.table.setSelection(item);
      }
      if (savedItem != null) {
        // Keep a description the user typed and has not saved; the file now has the new variables.
        rereadConfigFileSummary(savedItem);
      }

      needingEnvironmentRefresh = true;

      MessageBox done = new MessageBox(shell, SWT.OK | SWT.ICON_INFORMATION);
      done.setText(
          BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ImportVariables.Saved.Title"));
      done.setMessage(
          BaseMessages.getString(
              PKG,
              "LifecycleEnvironmentDialog.ImportVariables.Saved.Message",
              Integer.toString(confirmed.size()),
              realConfigFilename));
      done.open();
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ImportVariables.Error.Title"),
          BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ImportVariables.Error.Message"),
          e);
    } finally {
      if (shell != null && !shell.isDisposed()) {
        shell.setCursor(null);
      }
    }
  }

  /**
   * Pick an existing configuration file from the environment list, or create a new one.
   *
   * @return selected/created path (may contain variables), or null if cancelled
   */
  private String chooseConfigFileForImport(List<String> configurationFiles, String projectName)
      throws Exception {
    String createNewLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.ImportVariables.CreateNewOption");

    if (configurationFiles != null && !configurationFiles.isEmpty()) {
      List<String> choices = new ArrayList<>(configurationFiles);
      choices.add(createNewLabel);
      EnterSelectionDialog selectionDialog =
          new EnterSelectionDialog(
              shell,
              choices.toArray(new String[0]),
              BaseMessages.getString(
                  PKG, "LifecycleEnvironmentDialog.ImportVariables.SelectConfig.Title"),
              BaseMessages.getString(
                  PKG, "LifecycleEnvironmentDialog.ImportVariables.SelectConfig.Message"));
      selectionDialog.setAvoidQuickSearch();
      String selected = selectionDialog.open();
      if (selected == null) {
        return null;
      }
      if (!createNewLabel.equals(selected)) {
        return selected;
      }
    }

    return promptNewConfigFilename(projectName);
  }

  private String promptNewConfigFilename(String projectName) throws Exception {
    String environmentName = Const.NVL(wName.getText(), projectName);
    String defaultName = EnvironmentVariablesImportHelper.defaultConfigFilename(environmentName);

    FileObject startFile;
    ProjectConfig projectConfig =
        ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
    if (projectConfig != null) {
      String filename =
          projectConfig.getProjectHome()
              + Const.FILE_SEPARATOR
              + ".."
              + Const.FILE_SEPARATOR
              + defaultName;
      startFile = HopVfs.getFileObject(variables.resolve(filename));
    } else {
      startFile = HopVfs.getFileObject(defaultName);
    }

    return BaseDialog.presentFileDialog(
        true,
        shell,
        null,
        variables,
        startFile,
        new String[] {CONST_JSON, "*"},
        new String[] {
          BaseMessages.getString(
              PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_JS),
          BaseMessages.getString(
              PKG, CONST_LIFECYCLE_ENVIRONMENT_DIALOG_IMPORT_VARIABLES_FILE_FILTER_AL)
        },
        true);
  }

  private void ok() {

    try {
      String environmentName = wName.getText();
      if (StringUtils.isEmpty(environmentName)) {
        throw new HopException("Please give your environment a name");
      }
      if (StringUtils.isNotEmpty(originalName) && !originalName.equals(environmentName)) {
        wName.setText(originalName);
        throw new HopException(
            "Sorry, renaming environment '" + originalName + "' is not supported.");
      }

      if (!isFormatLocaleValid()) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "LifecycleEnvironmentDialog.Error.UnknownFormatLocale",
                wFormatLocale.getText()));
      }

      saveConfigFileDescriptions();
      getInfo(environment);
      if (dialogExtension != null) {
        dialogExtension.getContext().setProjectName(environment.getProjectName());
        dialogExtension.getContext().setEnvironmentName(environment.getName());
        dialogExtension.getContext().setPurpose(environment.getPurpose());
        dialogExtension
            .getContext()
            .setConfigurationFiles(new ArrayList<>(environment.getConfigurationFiles()));
        dialogExtension.runSaveCallbacks();
        dialogExtension.getContext().copyAttributesTo(environment);
      }
      returnValue = environment.getName();

      dispose();
    } catch (Exception e) {
      new ErrorDialog(shell, CONST_ERROR, "There is a configuration error in the environment", e);
    }
  }

  private void cancel() {
    needingEnvironmentRefresh = false;
    returnValue = null;

    dispose();
  }

  public void dispose() {
    props.setScreen(new WindowProperty(shell));
    shell.dispose();
  }

  /**
   * The home folder of the project this environment belongs to, with variables expanded. Empty when
   * the project is unknown or has no home configured.
   */
  private String projectHomeOf(String projectName) {
    if (StringUtils.isEmpty(projectName)) {
      return null;
    }
    try {
      ProjectsConfig config = ProjectsConfigSingleton.getConfig();
      ProjectConfig projectConfig = config == null ? null : config.findProjectConfig(projectName);
      String home = projectConfig == null ? null : projectConfig.getProjectHome();
      return StringUtils.isEmpty(home) ? null : variables.resolve(home);
    } catch (Exception e) {
      // Best effort: an unreadable projects config must not stop the dialog from opening.
      return null;
    }
  }

  private void getData() {
    loadingData = true;
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();

    String developmentLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.Development");
    String testingLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.Testing");
    String acceptanceLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.Acceptance");
    String productionLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.Production");
    String continuousIntegrationLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.CI");
    String commonBuildLabel =
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Purpose.Text.CB");

    knownPurposeSuffixes =
        LifecycleEnvironmentNaming.knownPurposeSuffixes(
            developmentLabel,
            testingLabel,
            acceptanceLabel,
            productionLabel,
            continuousIntegrationLabel,
            commonBuildLabel);

    wProject.setItems(config.listProjectConfigNames().toArray(new String[0]));
    wPurpose.setItems(
        developmentLabel,
        testingLabel,
        acceptanceLabel,
        productionLabel,
        continuousIntegrationLabel,
        commonBuildLabel);

    // Setting project/purpose may fire Modify and update the suggested name for new envs.
    wPurpose.setText(Const.NVL(environment.getPurpose(), ""));
    wProject.setText(Const.NVL(environment.getProjectName(), ""));
    wCanvasText.setText(Const.NVL(environment.getCanvasText(), ""));

    if (StringUtils.isNotEmpty(environment.getName())) {
      // Provided name (edit or rare pre-fill): do not auto-overwrite.
      nameAutoManaged = false;
      setNameText(environment.getName());
    } else if (isNewEnvironment()) {
      nameAutoManaged = true;
      // Project/purpose listeners may already have suggested a name; ensure we do so if not.
      updateSuggestedName();
    } else {
      setNameText("");
    }

    wConfigFiles.table.removeAll();
    configFileSummaries.clear();
    for (int i = 0; i < environment.getConfigurationFiles().size(); i++) {
      String configurationFile = environment.getConfigurationFiles().get(i);
      TableItem item = new TableItem(wConfigFiles.table, SWT.NONE);
      item.setText(COL_FILENAME, Const.NVL(configurationFile, ""));
      loadConfigFileIntoRow(item);
    }
    if (environment.getConfigurationFiles().isEmpty()) {
      new TableItem(wConfigFiles.table, SWT.NONE);
    }
    wConfigFiles.setRowNums();
    wConfigFiles.optWidth(true);

    // Select the first configuration file by default
    // That way you can immediately hit the edit button
    //
    if (!environment.getConfigurationFiles().isEmpty()) {
      wConfigFiles.setSelection(new int[] {0});
    }

    selectFormatLocale(environment.getFormatLocale());
    selectTimeZone(environment.getTimeZone());
    refreshRegionalPreview();
    loadingData = false;
  }

  private void selectFormatLocale(String localeCode) {
    if (StringUtils.isEmpty(localeCode)) {
      wFormatLocale.setText(inheritLabel());
      return;
    }
    Locale locale = EnvUtil.createLocale(localeCode);
    int index = locale == null ? -1 : localeList.indexOf(locale);
    if (index < 0 && locale != null) {
      localeList = new ArrayList<>(localeList);
      localeList.add(locale);
      wFormatLocale.setItems(localeComboItems());
      index = localeList.indexOf(locale);
    }
    if (index >= 0) {
      wFormatLocale.select(index + 1);
      wFormatLocale.setText(wFormatLocale.getItem(index + 1));
    } else {
      wFormatLocale.setText(localeCode);
    }
  }

  private void selectTimeZone(String timeZoneId) {
    if (StringUtils.isEmpty(timeZoneId)) {
      wTimeZone.setText(inheritLabel());
      return;
    }
    wTimeZone.setText(timeZoneId);
  }

  private boolean isNewEnvironment() {
    return StringUtils.isEmpty(originalName);
  }

  /**
   * When creating a new environment, keep the name field in sync with project + purpose until the
   * user edits the name manually.
   */
  private void updateSuggestedName() {
    if (!isNewEnvironment()
        || !nameAutoManaged
        || wName == null
        || wProject == null
        || wPurpose == null) {
      return;
    }

    String suggested =
        LifecycleEnvironmentNaming.suggestEnvironmentName(
            wProject.getText(), wPurpose.getText(), knownPurposeSuffixes);
    lastSuggestedName = suggested;
    setNameText(suggested);
  }

  private void setNameText(String text) {
    updatingSuggestedName = true;
    try {
      wName.setText(Const.NVL(text, ""));
    } finally {
      updatingSuggestedName = false;
    }
  }

  private void onNameModified() {
    if (updatingSuggestedName || !isNewEnvironment()) {
      return;
    }
    String current = wName.getText();
    // Cleared field or still matching last suggestion → keep auto-managing.
    if (StringUtils.isEmpty(current)
        || (lastSuggestedName != null && current.equals(lastSuggestedName))) {
      nameAutoManaged = true;
    } else {
      nameAutoManaged = false;
    }
  }

  private void getInfo(LifecycleEnvironment env) {
    env.setName(wName.getText());
    env.setPurpose(wPurpose.getText());
    env.setProjectName(wProject.getText());
    env.setCanvasText(wCanvasText.getText());
    Locale formatLocale = selectedFormatLocale();
    env.setFormatLocale(formatLocale == null ? null : formatLocale.toString());
    env.setTimeZone(selectedTimeZoneId());

    env.getConfigurationFiles().clear();
    for (TableItem item : wConfigFiles.getNonEmptyItems()) {
      String filename = item.getText(COL_FILENAME);
      if (StringUtils.isNotEmpty(filename)) {
        env.getConfigurationFiles().add(filename);
      }
    }
  }

  /**
   * SWT's {@code ModifyEvent} no longer carries the cell coordinates, so look at every row. A
   * description edit leaves the resolved path alone and is picked up on the next hover.
   */
  private void onConfigFileCellChanged(ModifyEvent event) {
    if (wConfigFiles == null || wConfigFiles.table.isDisposed()) {
      return;
    }
    for (TableItem item : wConfigFiles.table.getItems()) {
      if (item.isDisposed()) {
        continue;
      }
      String filename = item.getText(COL_FILENAME);
      String resolved = StringUtils.isEmpty(filename) ? "" : variables.resolve(filename);
      String previous = Const.NVL((String) item.getData(DATA_RESOLVED_FILENAME), "");
      if (!resolved.equals(previous)) {
        loadConfigFileIntoRow(item);
      }
    }
  }

  private void onConfigFileHover(Event event) {
    if (wConfigFiles == null || wConfigFiles.table.isDisposed()) {
      return;
    }
    TableItem item = wConfigFiles.table.getItem(new Point(event.x, event.y));
    String tip = "";
    if (item != null && !item.isDisposed() && StringUtils.isNotEmpty(item.getText(COL_FILENAME))) {
      String resolved = variables.resolve(item.getText(COL_FILENAME));
      EnvironmentConfigFileSummary summary = configFileSummaries.get(resolved);
      if (summary == null) {
        summary = EnvironmentConfigFileSummary.read(resolved);
        configFileSummaries.put(resolved, summary);
        item.setData(DATA_RESOLVED_FILENAME, resolved);
      }
      tip = summary.tooltip(item.getText(COL_DESCRIPTION));
    }
    wConfigFiles.table.setToolTipText("");
    wConfigFiles.table.setToolTipText(tip);
  }

  /** Read the file named on the row and show its description. */
  private void loadConfigFileIntoRow(TableItem item) {
    if (item == null || item.isDisposed()) {
      return;
    }
    String filename = item.getText(COL_FILENAME);
    if (StringUtils.isEmpty(filename)) {
      item.setData(DATA_RESOLVED_FILENAME, "");
      return;
    }
    String resolved = variables.resolve(filename);
    EnvironmentConfigFileSummary summary = EnvironmentConfigFileSummary.read(resolved);
    configFileSummaries.put(resolved, summary);
    item.setData(DATA_RESOLVED_FILENAME, resolved);
    item.setText(COL_DESCRIPTION, Const.NVL(summary.getDescription(), ""));
  }

  /** Re-read the file after its variables changed, keeping the description typed in the cell. */
  private void rereadConfigFileSummary(TableItem item) {
    if (item == null || item.isDisposed()) {
      return;
    }
    String filename = item.getText(COL_FILENAME);
    if (StringUtils.isEmpty(filename)) {
      item.setData(DATA_RESOLVED_FILENAME, "");
      return;
    }
    String resolved = variables.resolve(filename);
    configFileSummaries.remove(resolved);
    EnvironmentConfigFileSummary summary = EnvironmentConfigFileSummary.read(resolved);
    configFileSummaries.put(resolved, summary);
    item.setData(DATA_RESOLVED_FILENAME, resolved);
  }

  /**
   * Write description edits back into the configuration files. A file whose description did not
   * change is not rewritten.
   */
  private void saveConfigFileDescriptions() throws HopException {
    for (TableItem item : wConfigFiles.getNonEmptyItems()) {
      String filename = item.getText(COL_FILENAME);
      if (StringUtils.isEmpty(filename)) {
        continue;
      }
      String resolved = variables.resolve(filename);
      try {
        EnvironmentConfigFileSummary.saveDescriptionIfChanged(
            resolved, item.getText(COL_DESCRIPTION));
      } catch (HopException e) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "LifecycleEnvironmentDialog.ConfigFile.SaveDescription.Error", resolved),
            e);
      }
    }
  }

  private static boolean sameDescription(String stored, String cell) {
    return StringUtils.equals(StringUtils.trimToEmpty(stored), StringUtils.trimToEmpty(cell));
  }

  /**
   * Gets needingEnvironmentRefresh
   *
   * @return value of needingEnvironmentRefresh
   */
  public boolean isNeedingEnvironmentRefresh() {
    return needingEnvironmentRefresh;
  }
}
