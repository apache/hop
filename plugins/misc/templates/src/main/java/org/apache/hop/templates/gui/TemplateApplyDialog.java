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

package org.apache.hop.templates.gui;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.projects.ProjectsServiceLocator;
import org.apache.hop.core.security.HopSecurity;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.templates.catalog.AvailableTemplate;
import org.apache.hop.templates.catalog.TemplateCatalogs;
import org.apache.hop.templates.engine.ConflictPolicy;
import org.apache.hop.templates.engine.HopVersions;
import org.apache.hop.templates.engine.PlannedFile;
import org.apache.hop.templates.engine.PlannedVariable;
import org.apache.hop.templates.engine.ProjectFolderTarget;
import org.apache.hop.templates.engine.ReviewItem;
import org.apache.hop.templates.engine.TemplateApplier;
import org.apache.hop.templates.engine.TemplateApplyOptions;
import org.apache.hop.templates.engine.TemplatePackage;
import org.apache.hop.templates.engine.TemplatePlan;
import org.apache.hop.templates.engine.TemplatePlanner;
import org.apache.hop.templates.gui.TemplateGuiSupport.Purpose;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateType;
import org.apache.hop.templates.model.TemplateVariable;
import org.apache.hop.templates.model.VariableScope;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.security.HopSecurityUi;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiEnableProjectExtension;
import org.apache.hop.ui.hopgui.HopGuiExtensionPoint;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.BusyIndicator;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;

/**
 * Adds one template: to the active project, to a folder of it, or as a new project. The user fills
 * in where it goes, its variables and options, can preview what it does, and adds it. Nothing runs
 * when a template is added.
 */
public class TemplateApplyDialog {
  private static final Class<?> PKG = TemplatesGuiPlugin.class;

  /** The variables Hop GUI sets for the active project and environment. */
  static final String VARIABLE_PROJECT_NAME = "HOP_PROJECT_NAME";

  static final String VARIABLE_ENVIRONMENT_NAME = "HOP_ENVIRONMENT_NAME";

  private final Shell parent;
  private final IVariables variables;
  private final ILogChannel log;
  private final AvailableTemplate template;
  private final Purpose purpose;
  private final String folder;

  private Shell shell;
  private Path workFolder;
  private TemplatePackage templatePackage;
  private TemplateDescriptor descriptor;
  private boolean newProject;
  private IProjectsService projects;
  private IPluginInstallService installService;

  /** The project items go into; {@code null} for a new project. */
  private String projectName;

  private String projectHome;

  private Text wProjectName;
  private TextVar wHome;
  private Text wEnvironmentName;
  private Text wFolder;
  private Combo wEnvironment;
  private final Map<String, TextVar> wValues = new LinkedHashMap<>();
  private Combo wConflicts;
  private Button wOverwriteVariables;
  private Button wEula;
  private Button wInstallPlugins;
  private TableView wPlan;
  private Button wAdd;

  private boolean homeEdited;
  private boolean environmentEdited;
  private boolean added;

  /**
   * @param parent the parent shell
   * @param variables the variables of Hop GUI
   * @param log where to log to
   * @param template the template to add
   * @param purpose where the user started from
   * @param folder for {@link Purpose#ITEMS_IN_FOLDER}: the folder the items go into
   */
  public TemplateApplyDialog(
      Shell parent,
      IVariables variables,
      ILogChannel log,
      AvailableTemplate template,
      Purpose purpose,
      String folder) {
    this.parent = parent;
    this.variables = variables;
    this.log = log;
    this.template = template;
    this.purpose = purpose;
    this.folder = folder;
  }

  /**
   * @return true when the template was added
   */
  public boolean open() {
    try {
      if (!prepare()) {
        return false;
      }
      createShell();
      Display display = parent.getDisplay();
      while (!shell.isDisposed()) {
        if (!display.readAndDispatch()) {
          display.sleep();
        }
      }
      return added;
    } finally {
      deleteWorkFolder();
    }
  }

  /** Fetch the template and find where it goes. False when there is nothing to show. */
  @SuppressWarnings("java:S5443") // an owner-only temporary folder, used by this process only
  private boolean prepare() {
    HopException[] error = new HopException[1];
    BusyIndicator.showWhile(
        parent.getDisplay(),
        () -> {
          try {
            workFolder = Files.createTempDirectory("hop-template");
            templatePackage = new TemplateCatalogs(log, variables).fetch(template, workFolder);
          } catch (HopException e) {
            error[0] = e;
          } catch (Exception e) {
            error[0] = new HopException("Unable to create a temporary folder", e);
          }
        });
    if (error[0] != null) {
      showError("TemplateApplyDialog.Error.Fetch", error[0]);
      return false;
    }
    descriptor = templatePackage.getDescriptor();
    newProject = descriptor.getType() == TemplateType.PROJECT;
    try {
      projects = ProjectsServiceLocator.find(log, variables);
      installService = PluginInstallServiceLocator.find(log, variables);
    } catch (HopException e) {
      showError("TemplateApplyDialog.Error.Prepare", e);
      return false;
    }
    if (projects == null) {
      showMessage("TemplateApplyDialog.NoProjects");
      return false;
    }
    if (!newProject) {
      projectName = StringUtils.trimToNull(variables.getVariable(VARIABLE_PROJECT_NAME));
      try {
        projectHome = projectName == null ? null : projects.getProjectHome(projectName, variables);
      } catch (HopException e) {
        showError("TemplateApplyDialog.Error.Prepare", e);
        return false;
      }
      if (projectHome == null) {
        showMessage("TemplateApplyDialog.NoActiveProject");
        return false;
      }
    }
    return true;
  }

  private void createShell() {
    shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE | SWT.MAX);
    PropsUi.setLook(shell);
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    shell.setText(
        BaseMessages.getString(
            PKG,
            newProject ? "TemplateApplyDialog.Shell.NewProject" : "TemplateApplyDialog.Shell.Add",
            Const.NVL(descriptor.getTitle(), descriptor.getId())));
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    shell.setLayout(layout);

    Button wPreview = new Button(shell, SWT.PUSH);
    wPreview.setText(BaseMessages.getString(PKG, "TemplateApplyDialog.Button.Preview"));
    wPreview.addListener(SWT.Selection, e -> preview());
    wAdd = new Button(shell, SWT.PUSH);
    wAdd.setText(
        BaseMessages.getString(
            PKG,
            newProject
                ? "TemplateApplyDialog.Button.CreateProject"
                : "TemplateApplyDialog.Button.Add"));
    wAdd.addListener(SWT.Selection, e -> add());
    Button wCancel = new Button(shell, SWT.PUSH);
    wCancel.setText(BaseMessages.getString("System.Button.Cancel"));
    wCancel.addListener(SWT.Selection, e -> shell.dispose());
    BaseTransformDialog.positionBottomButtons(
        shell, new Button[] {wPreview, wAdd, wCancel}, PropsUi.getMargin(), null);

    SashForm sash = new SashForm(shell, SWT.VERTICAL);
    PropsUi.setLook(sash);
    FormData fdSash = new FormData();
    fdSash.left = new FormAttachment(0, 0);
    fdSash.top = new FormAttachment(0, 0);
    fdSash.right = new FormAttachment(100, 0);
    fdSash.bottom = new FormAttachment(wPreview, -2 * PropsUi.getMargin());
    sash.setLayoutData(fdSash);

    ScrolledComposite scrolled = new ScrolledComposite(sash, SWT.V_SCROLL | SWT.H_SCROLL);
    Composite form = new Composite(scrolled, SWT.NONE);
    PropsUi.setLook(form);
    FormLayout formLayout = new FormLayout();
    formLayout.marginRight = 2 * PropsUi.getFormMargin();
    formLayout.marginBottom = 2 * PropsUi.getFormMargin();
    form.setLayout(formLayout);

    Control last = addHeader(form);
    last = newProject ? addNewProjectGroup(form, last) : addItemsGroup(form, last);
    last = addVariablesGroup(form, last);
    addOptionsGroup(form, last);

    scrolled.setContent(form);
    scrolled.setExpandHorizontal(true);
    scrolled.setExpandVertical(true);
    form.pack();
    scrolled.setMinSize(form.computeSize(SWT.DEFAULT, SWT.DEFAULT));

    Composite planComposite = new Composite(sash, SWT.NONE);
    planComposite.setLayout(new FillLayout());
    ColumnInfo[] columns = {
      readOnlyColumn("TemplateApplyDialog.Column.What"),
      readOnlyColumn("TemplateApplyDialog.Column.Item"),
      readOnlyColumn("TemplateApplyDialog.Column.Result"),
    };
    wPlan =
        new TableView(
            variables,
            planComposite,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.SINGLE | SWT.V_SCROLL,
            columns,
            0,
            true,
            null,
            PropsUi.getInstance(),
            false);
    PropsUi.setLook(wPlan);
    sash.setWeights(60, 40);

    enableAdd();
    BaseTransformDialog.setSize(shell);
    shell.setSize(Math.max(shell.getSize().x, 900), Math.max(shell.getSize().y, 700));
    shell.open();
  }

  private static ColumnInfo readOnlyColumn(String key) {
    return new ColumnInfo(
        BaseMessages.getString(PKG, key), ColumnInfo.COLUMN_TYPE_TEXT, false, true);
  }

  private Control addHeader(Composite form) {
    Text wHeader = new Text(form, SWT.MULTI | SWT.READ_ONLY | SWT.WRAP);
    PropsUi.setLook(wHeader);
    StringBuilder header = new StringBuilder();
    header
        .append(Const.NVL(descriptor.getTitle(), descriptor.getId()))
        .append("  (")
        .append(descriptor.getId())
        .append(' ')
        .append(Const.NVL(descriptor.getVersion(), ""))
        .append(')');
    if (StringUtils.isNotBlank(descriptor.getLicence())) {
      header
          .append(Const.CR)
          .append(
              BaseMessages.getString(
                  PKG, "TemplatesDialog.Details.Licence", descriptor.getLicence()));
    }
    if (StringUtils.isNotBlank(descriptor.getDescription())) {
      header.append(Const.CR).append(Const.CR).append(descriptor.getDescription().trim());
    }
    wHeader.setText(header.toString());
    FormData fdHeader = new FormData();
    fdHeader.left = new FormAttachment(0, 0);
    fdHeader.top = new FormAttachment(0, 0);
    fdHeader.right = new FormAttachment(100, 0);
    fdHeader.width = 600;
    wHeader.setLayoutData(fdHeader);
    return wHeader;
  }

  private Group newGroup(Composite form, Control above, String key) {
    Group group = new Group(form, SWT.SHADOW_NONE);
    PropsUi.setLook(group);
    group.setText(BaseMessages.getString(PKG, key));
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    group.setLayout(layout);
    FormData fdGroup = new FormData();
    fdGroup.left = new FormAttachment(0, 0);
    fdGroup.top = new FormAttachment(above, 2 * PropsUi.getMargin());
    fdGroup.right = new FormAttachment(100, 0);
    group.setLayoutData(fdGroup);
    return group;
  }

  /** A label in the left column of a group, next to {@code above}'s row. */
  private static Label label(Composite group, Control above, String text, String toolTip) {
    Label label = new Label(group, SWT.RIGHT);
    PropsUi.setLook(label);
    label.setText(text);
    if (toolTip != null) {
      label.setToolTipText(toolTip);
    }
    FormData fd = new FormData();
    fd.left = new FormAttachment(0, 0);
    fd.right = new FormAttachment(PropsUi.getInstance().getMiddlePct(), -PropsUi.getMargin());
    fd.top =
        above == null
            ? new FormAttachment(0, PropsUi.getMargin())
            : new FormAttachment(above, PropsUi.getMargin());
    label.setLayoutData(fd);
    return label;
  }

  private static void fieldLayout(Control field, Label label, Control right) {
    FormData fd = new FormData();
    fd.left = new FormAttachment(PropsUi.getInstance().getMiddlePct(), 0);
    fd.top = new FormAttachment(label, 0, SWT.CENTER);
    fd.right =
        right == null
            ? new FormAttachment(100, 0)
            : new FormAttachment(right, -PropsUi.getMargin());
    field.setLayoutData(fd);
  }

  private Control addNewProjectGroup(Composite form, Control above) {
    Group group = newGroup(form, above, "TemplateApplyDialog.Group.NewProject");

    Label wlName =
        label(
            group,
            null,
            BaseMessages.getString(PKG, "TemplateApplyDialog.ProjectName.Label"),
            null);
    wProjectName = new Text(group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wProjectName);
    fieldLayout(wProjectName, wlName, null);

    Label wlHome =
        label(
            group,
            wProjectName,
            BaseMessages.getString(PKG, "TemplateApplyDialog.Home.Label"),
            BaseMessages.getString(PKG, "TemplateApplyDialog.Home.Tooltip"));
    Button wBrowse = new Button(group, SWT.PUSH);
    wBrowse.setText(BaseMessages.getString("System.Button.Browse"));
    FormData fdBrowse = new FormData();
    fdBrowse.right = new FormAttachment(100, 0);
    fdBrowse.top = new FormAttachment(wlHome, 0, SWT.CENTER);
    wBrowse.setLayoutData(fdBrowse);
    wHome = new TextVar(variables, group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wHome);
    fieldLayout(wHome, wlHome, wBrowse);
    wBrowse.addListener(
        SWT.Selection,
        e -> {
          BaseDialog.presentDirectoryDialog(shell, wHome, variables);
          homeEdited = true;
        });

    Label wlEnvironment =
        label(
            group,
            wHome,
            BaseMessages.getString(PKG, "TemplateApplyDialog.EnvironmentName.Label"),
            BaseMessages.getString(PKG, "TemplateApplyDialog.EnvironmentName.Tooltip"));
    wEnvironmentName = new Text(group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wEnvironmentName);
    fieldLayout(wEnvironmentName, wlEnvironment, null);

    // The home and environment follow the name until the user changes them.
    wProjectName.addListener(SWT.Modify, e -> projectNameChanged());
    wHome.getTextWidget().addListener(SWT.KeyUp, e -> homeEdited = true);
    wHome.addModifyListener(e -> enableAdd());
    wEnvironmentName.addListener(SWT.KeyUp, e -> environmentEdited = true);
    return group;
  }

  private void projectNameChanged() {
    String name = wProjectName.getText().trim();
    if (!homeEdited) {
      wHome.setText(Const.NVL(projects.suggestProjectHome(name, variables), ""));
    }
    if (!environmentEdited) {
      wEnvironmentName.setText(name.isEmpty() ? "" : name + "-dev");
    }
    enableAdd();
  }

  private Control addItemsGroup(Composite form, Control above) {
    Group group = newGroup(form, above, "TemplateApplyDialog.Group.Items");

    Label wlProject =
        label(group, null, BaseMessages.getString(PKG, "TemplateApplyDialog.Project.Label"), null);
    Text wProject = new Text(group, SWT.SINGLE | SWT.LEFT | SWT.BORDER | SWT.READ_ONLY);
    PropsUi.setLook(wProject);
    wProject.setText(projectName + "  (" + projectHome + ")");
    fieldLayout(wProject, wlProject, null);

    Label wlFolder =
        label(
            group,
            wProject,
            BaseMessages.getString(PKG, "TemplateApplyDialog.Folder.Label"),
            BaseMessages.getString(PKG, "TemplateApplyDialog.Folder.Tooltip"));
    wFolder = new Text(group, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wFolder);
    fieldLayout(wFolder, wlFolder, null);
    // The planner's default: the template's install folder, else its id.
    String defaultFolder =
        StringUtils.defaultIfBlank(
            descriptor.getInstall() == null ? null : descriptor.getInstall().getFolder(),
            descriptor.getId());
    if (purpose == Purpose.ITEMS_IN_FOLDER && folder != null) {
      try {
        String relative = TemplateGuiSupport.relativeFolder(projectHome, folder);
        if (!relative.isEmpty()) {
          defaultFolder = relative + "/" + defaultFolder;
        }
      } catch (HopException e) {
        log.logError(e.getMessage());
      }
    }
    wFolder.setText(defaultFolder);

    Label wlEnvironment =
        label(
            group,
            wFolder,
            BaseMessages.getString(PKG, "TemplateApplyDialog.Environment.Label"),
            BaseMessages.getString(PKG, "TemplateApplyDialog.Environment.Tooltip"));
    wEnvironment = new Combo(group, SWT.READ_ONLY | SWT.BORDER);
    PropsUi.setLook(wEnvironment);
    fieldLayout(wEnvironment, wlEnvironment, null);
    List<String> environments = new ArrayList<>(projects.listEnvironments(projectName));
    wEnvironment.add("");
    environments.forEach(wEnvironment::add);
    String active = variables.getVariable(VARIABLE_ENVIRONMENT_NAME);
    int index = environments.indexOf(active);
    wEnvironment.select(index >= 0 ? index + 1 : (environments.isEmpty() ? 0 : 1));
    return group;
  }

  private Control addVariablesGroup(Composite form, Control above) {
    Group group = newGroup(form, above, "TemplateApplyDialog.Group.Variables");
    List<TemplateVariable> templateVariables =
        descriptor.getVariables() == null ? List.of() : descriptor.getVariables();
    Control last = null;
    if (templateVariables.isEmpty()) {
      Label none = new Label(group, SWT.LEFT);
      PropsUi.setLook(none);
      none.setText(BaseMessages.getString(PKG, "TemplateApplyDialog.NoVariables"));
      FormData fd = new FormData();
      fd.left = new FormAttachment(0, 0);
      fd.top = new FormAttachment(0, 0);
      none.setLayoutData(fd);
      return group;
    }
    for (TemplateVariable variable : templateVariables) {
      String where =
          variable.effectiveScope() == VariableScope.PROJECT
              ? BaseMessages.getString(PKG, "TemplateApplyDialog.Variable.InProject")
              : BaseMessages.getString(PKG, "TemplateApplyDialog.Variable.InEnvironment");
      String toolTip =
          Const.NVL(variable.getDescription(), "")
              + (variable.getExample() == null
                  ? ""
                  : Const.CR
                      + BaseMessages.getString(
                          PKG, "TemplateApplyDialog.Variable.Example", variable.getExample()))
              + Const.CR
              + where;
      Label wlVariable = label(group, last, variable.getName(), toolTip.trim());
      TextVar wValue =
          new TextVar(
              variables,
              group,
              SWT.SINGLE | SWT.LEFT | SWT.BORDER | (variable.isSecret() ? SWT.PASSWORD : SWT.NONE));
      PropsUi.setLook(wValue);
      wValue.setToolTipText(toolTip.trim());
      wValue.setText(Const.NVL(variable.getDefaultValue(), ""));
      fieldLayout(wValue, wlVariable, null);
      wValues.put(variable.getName(), wValue);
      last = wValue;
    }
    return group;
  }

  private void addOptionsGroup(Composite form, Control above) {
    Group group = newGroup(form, above, "TemplateApplyDialog.Group.Options");
    Control last = null;
    if (!newProject) {
      Label wlConflicts =
          label(
              group,
              null,
              BaseMessages.getString(PKG, "TemplateApplyDialog.Conflicts.Label"),
              null);
      wConflicts = new Combo(group, SWT.READ_ONLY | SWT.BORDER);
      PropsUi.setLook(wConflicts);
      for (ConflictPolicy policy : ConflictPolicy.values()) {
        wConflicts.add(policy.getDescription());
      }
      wConflicts.select(ConflictPolicy.SKIP.ordinal());
      fieldLayout(wConflicts, wlConflicts, null);

      Label wlOverwrite =
          label(
              group,
              wConflicts,
              BaseMessages.getString(PKG, "TemplateApplyDialog.OverwriteVariables.Label"),
              null);
      wOverwriteVariables = new Button(group, SWT.CHECK);
      PropsUi.setLook(wOverwriteVariables);
      fieldLayout(wOverwriteVariables, wlOverwrite, null);
      last = wOverwriteVariables;
    }
    if (descriptor.getEula() != null) {
      Label wlEula =
          label(group, last, BaseMessages.getString(PKG, "TemplateApplyDialog.Eula.Label"), null);
      wEula = new Button(group, SWT.CHECK);
      PropsUi.setLook(wEula);
      wEula.setText(
          BaseMessages.getString(
              PKG,
              "TemplateApplyDialog.Eula.Text",
              Const.NVL(descriptor.getEula().getUrl(), ""),
              StringUtils.defaultIfBlank(descriptor.getEula().getVersion(), "1")));
      wEula.addListener(SWT.Selection, e -> enableAdd());
      fieldLayout(wEula, wlEula, null);
      last = wEula;
    }
    if (descriptor.getRequires() != null && !descriptor.getRequires().isEmpty()) {
      Label wlInstall =
          label(
              group,
              last,
              BaseMessages.getString(PKG, "TemplateApplyDialog.InstallPlugins.Label"),
              BaseMessages.getString(PKG, "TemplateApplyDialog.InstallPlugins.Tooltip"));
      wInstallPlugins = new Button(group, SWT.CHECK);
      PropsUi.setLook(wInstallPlugins);
      wInstallPlugins.setEnabled(
          installService != null && HopSecurity.allows(Permission.PLUGIN_MANAGE));
      fieldLayout(wInstallPlugins, wlInstall, null);
      last = wInstallPlugins;
    }
    if (last == null) {
      Label none = new Label(group, SWT.LEFT);
      PropsUi.setLook(none);
      none.setText(BaseMessages.getString(PKG, "TemplateApplyDialog.NoOptions"));
      FormData fd = new FormData();
      fd.left = new FormAttachment(0, 0);
      fd.top = new FormAttachment(0, 0);
      none.setLayoutData(fd);
    }
  }

  private void enableAdd() {
    boolean ready = wEula == null || wEula.getSelection();
    if (newProject) {
      ready &= !wProjectName.getText().isBlank() && !wHome.getText().isBlank();
    }
    wAdd.setEnabled(ready);
  }

  // ---------------------------------------------------------------------------------------------
  // Planning and adding

  /** A plan and the target it was made for. */
  private record Planned(TemplatePlan plan, ProjectFolderTarget target) {}

  private TemplateApplyOptions options() {
    TemplateApplyOptions options = new TemplateApplyOptions();
    Map<String, String> values = new LinkedHashMap<>();
    wValues.forEach((name, widget) -> values.put(name, widget.getText()));
    options.setValues(values);
    if (!newProject) {
      options.setFolder(wFolder.getText().trim());
      options.setConflicts(ConflictPolicy.values()[Math.max(0, wConflicts.getSelectionIndex())]);
      options.setOverwriteVariables(wOverwriteVariables.getSelection());
      options.setEnvironment(StringUtils.trimToNull(wEnvironment.getText()));
    }
    if (wEula != null && wEula.getSelection()) {
      options.setEulaVersion(StringUtils.defaultIfBlank(descriptor.getEula().getVersion(), "1"));
    }
    options.setCatalogId(template.getCatalogId());
    options.setCatalogUrl(template.getListing().getConfiguredUrl());
    return options;
  }

  private Planned plan() throws HopException {
    ProjectFolderTarget target;
    if (newProject) {
      String name = wProjectName.getText().trim();
      String home = variables.resolve(wHome.getText().trim());
      if (name.isEmpty() || home.isEmpty()) {
        throw new HopException(
            BaseMessages.getString(PKG, "TemplateApplyDialog.Error.NameAndHome"));
      }
      target =
          ProjectFolderTarget.forNewProject(
              log,
              projects,
              name,
              home,
              StringUtils.trimToNull(wEnvironmentName.getText()),
              variables);
    } else {
      target = ProjectFolderTarget.forProject(log, projects, projectName, variables);
    }
    TemplatePlan plan =
        new TemplatePlanner(HopVersions.current(), installService)
            .plan(templatePackage, target, options());
    return new Planned(plan, target);
  }

  private Planned planShown() {
    Planned[] planned = new Planned[1];
    HopException[] error = new HopException[1];
    BusyIndicator.showWhile(
        shell.getDisplay(),
        () -> {
          try {
            planned[0] = plan();
          } catch (HopException e) {
            error[0] = e;
          }
        });
    if (error[0] != null) {
      wPlan.table.removeAll();
      addPlanRow("TemplateApplyDialog.What.Error", "", error[0].getMessage().trim());
      wPlan.optimizeTableView();
      return null;
    }
    showPlan(planned[0].plan());
    return planned[0];
  }

  private void preview() {
    planShown();
  }

  private void showPlan(TemplatePlan plan) {
    wPlan.table.removeAll();
    plan.getErrors().forEach(e -> addPlanRow("TemplateApplyDialog.What.Error", "", e));
    plan.getWarnings().forEach(w -> addPlanRow("TemplateApplyDialog.What.Warning", "", w));
    for (PlannedFile file : plan.getFiles()) {
      addPlanRow(
          file.isMetadata() ? "TemplateApplyDialog.What.Metadata" : "TemplateApplyDialog.What.File",
          file.getTarget(),
          BaseMessages.getString(PKG, "TemplateApplyDialog.FileAction." + file.getAction().name()));
    }
    for (PlannedVariable variable : plan.getVariables()) {
      String where =
          variable.getScope() == VariableScope.ENVIRONMENT && plan.getEnvironment() != null
              ? BaseMessages.getString(
                  PKG, "TemplateApplyDialog.Variable.InNamedEnvironment", plan.getEnvironment())
              : variable.getScope().getDescription();
      addPlanRow(
          "TemplateApplyDialog.What.Variable",
          variable.getName() + "  (" + where + ")",
          BaseMessages.getString(
              PKG, "TemplateApplyDialog.VariableAction." + variable.getAction().name()));
    }
    plan.getRequirementChanges()
        .forEach(c -> addPlanRow("TemplateApplyDialog.What.Requirement", c, ""));
    if (plan.getMissingPlugins() != null) {
      plan.getMissingPlugins()
          .forEach(
              m ->
                  addPlanRow(
                      "TemplateApplyDialog.What.Plugin",
                      m,
                      BaseMessages.getString(PKG, "TemplateApplyDialog.Plugin.Missing")));
    }
    for (ReviewItem review : plan.getReview()) {
      addPlanRow("TemplateApplyDialog.What.Review", review.getFile(), review.getWhat());
    }
    wPlan.optimizeTableView();
  }

  private void addPlanRow(String whatKey, String item, String result) {
    TableItem row = new TableItem(wPlan.table, SWT.NONE);
    row.setText(1, BaseMessages.getString(PKG, whatKey));
    row.setText(2, Const.NVL(item, ""));
    row.setText(3, Const.NVL(result, ""));
  }

  private void add() {
    Planned planned = planShown();
    if (planned == null) {
      return;
    }
    TemplatePlan plan = planned.plan();
    if (!plan.isApplicable()) {
      showMessage("TemplateApplyDialog.NotApplicable");
      return;
    }
    for (Permission permission : TemplateGuiSupport.neededPermissions(plan, newProject)) {
      if (!HopSecurityUi.check(permission)) {
        return;
      }
    }
    boolean install =
        wInstallPlugins != null
            && wInstallPlugins.getSelection()
            && plan.getMissingPlugins() != null
            && !plan.getMissingPlugins().isEmpty();
    if (install && !HopSecurityUi.check(Permission.PLUGIN_MANAGE)) {
      return;
    }
    HopException[] error = new HopException[1];
    BusyIndicator.showWhile(
        shell.getDisplay(),
        () -> {
          try {
            if (install) {
              installService.install(descriptor.getRequires().toInstallSpec());
            }
            new TemplateApplier().apply(plan, planned.target());
          } catch (HopException e) {
            error[0] = e;
          }
        });
    if (error[0] != null) {
      showError("TemplateApplyDialog.Error.Apply", error[0]);
      return;
    }
    added = true;
    String home = planned.target().getProjectHome();
    String newProjectName = newProject ? wProjectName.getText().trim() : null;
    String newEnvironmentName =
        newProject ? StringUtils.trimToNull(wEnvironmentName.getText()) : null;
    shell.dispose();
    afterAdding(plan, home, install, newProjectName, newEnvironmentName);
  }

  /** Switch to a new project, show the files and open those the template asks for. */
  private void afterAdding(
      TemplatePlan plan,
      String home,
      boolean installed,
      String newProjectName,
      String newEnvironmentName) {
    // Only a running Hop GUI has an explorer to refresh and tabs to open files in.
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null && (hopGui.getShell() == null || hopGui.getShell().isDisposed())) {
      hopGui = null;
    }
    try {
      if (newProject) {
        ExtensionPointHandler.callExtensionPoint(
            log,
            variables,
            HopGuiExtensionPoint.HopGuiEnableProject.id,
            new HopGuiEnableProjectExtension(newProjectName, newEnvironmentName));
      } else if (hopGui != null) {
        ExplorerPerspective.getInstance().refresh();
      }
      List<String> open =
          descriptor.getInstall() == null ? List.of() : descriptor.getInstall().getOpen();
      if (hopGui != null) {
        for (String filename : TemplateGuiSupport.filesToOpen(plan, home, open)) {
          hopGui.fileDelegate.fileOpen(filename);
        }
      }
    } catch (Exception e) {
      showError("TemplateApplyDialog.Error.AfterAdding", e);
    }
    StringBuilder message = new StringBuilder();
    message.append(
        BaseMessages.getString(
            PKG,
            "TemplateApplyDialog.Added.Message",
            Const.NVL(descriptor.getTitle(), descriptor.getId()),
            Long.toString(plan.getFiles().stream().filter(f -> f.getAction().writes()).count())));
    if (installed) {
      message.append(Const.CR).append(Const.CR);
      message.append(BaseMessages.getString(PKG, "TemplateApplyDialog.Added.Restart"));
    }
    if (!plan.getWarnings().isEmpty()) {
      message.append(Const.CR).append(Const.CR);
      message.append(String.join(Const.CR, plan.getWarnings()));
    }
    MessageBox box = new MessageBox(parent, SWT.OK | SWT.ICON_INFORMATION);
    box.setText(BaseMessages.getString(PKG, "TemplateApplyDialog.Added.Title"));
    box.setMessage(message.toString());
    box.open();
  }

  private void showError(String key, Exception e) {
    new ErrorDialog(
        shell == null || shell.isDisposed() ? parent : shell,
        BaseMessages.getString(PKG, "TemplatesDialog.Error.Title"),
        BaseMessages.getString(PKG, key),
        e);
  }

  private void showMessage(String key) {
    MessageBox box =
        new MessageBox(
            shell == null || shell.isDisposed() ? parent : shell, SWT.OK | SWT.ICON_WARNING);
    box.setText(BaseMessages.getString(PKG, "TemplateApplyDialog.Shell.Title"));
    box.setMessage(BaseMessages.getString(PKG, key));
    box.open();
  }

  private void deleteWorkFolder() {
    if (workFolder == null) {
      return;
    }
    try (var walk = Files.walk(workFolder)) {
      walk.sorted(Comparator.reverseOrder())
          .forEach(
              path -> {
                try {
                  Files.deleteIfExists(path);
                } catch (Exception e) {
                  // a temporary folder; the system cleans it up eventually
                }
              });
    } catch (Exception e) {
      // a temporary folder; the system cleans it up eventually
    }
  }
}
