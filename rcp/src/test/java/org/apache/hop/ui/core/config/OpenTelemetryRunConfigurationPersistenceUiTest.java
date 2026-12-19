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

package org.apache.hop.ui.core.config;

import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.ACTIVATION_ENABLED;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_ENDPOINT;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_PROTOCOL;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.OTEL_SERVICE_NAME;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.WIDGETS_PARENT_ID;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.WIDGET_ACTIVATION;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.WIDGET_ENDPOINT;
import static org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions.WIDGET_SERVICE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.engines.remote.RemotePipelineRunConfiguration;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.security.HopSecurityUi;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.pipeline.config.PipelineRunConfigurationEditor;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.apache.hop.ui.workflow.config.WorkflowRunConfigurationEditor;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engines.local.LocalWorkflowRunConfiguration;
import org.apache.hop.workflow.engines.remote.RemoteWorkflowRunConfiguration;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

/** Exercises the real editor extraction, engine rebuild and MetadataEditor.save() chains. */
@Tag("uitest")
class OpenTelemetryRunConfigurationPersistenceUiTest extends SwtBotTestBase {

  @TempDir private Path metadataFolder;

  private Shell shell;
  private HopGui hopGui;
  private Variables variables;
  private JsonMetadataProvider provider;
  private MockedStatic<MetadataPerspective> perspective;
  private MockedStatic<HopSecurityUi> security;

  @BeforeEach
  void openShell() throws Exception {
    ensureDisplay();
    // Register the projection and engines under test, not unrelated desktop GUI plugins.
    final var registry = GuiRegistry.getInstance();
    for (final var type :
        List.of(
            OpenTelemetryRunConfigurationOptions.class,
            LocalPipelineRunConfiguration.class,
            RemotePipelineRunConfiguration.class,
            LocalWorkflowRunConfiguration.class,
            RemoteWorkflowRunConfiguration.class)) {
      final var parentId =
          type == OpenTelemetryRunConfigurationOptions.class
              ? WIDGETS_PARENT_ID
              : type == LocalPipelineRunConfiguration.class
                      || type == RemotePipelineRunConfiguration.class
                  ? PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID
                  : WorkflowRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID;
      if (registry.findGuiElements(type.getName(), parentId) != null) {
        continue;
      }
      for (Class<?> ancestor = type; ancestor != null; ancestor = ancestor.getSuperclass()) {
        for (final var field : ancestor.getDeclaredFields()) {
          final var element = field.getAnnotation(GuiWidgetElement.class);
          if (element != null) {
            registry.addGuiWidgetElement(type.getName(), element, field);
          }
        }
      }
    }
    registry.sortAllElements();
    shell = new Shell(display);
    shell.setLayout(new FormLayout());
    perspective = mockStatic(MetadataPerspective.class);
    perspective.when(MetadataPerspective::getInstance).thenReturn(mock(MetadataPerspective.class));
    security = mockStatic(HopSecurityUi.class);
    security.when(() -> HopSecurityUi.check(Permission.METADATA_WRITE)).thenReturn(true);
    variables = new Variables();
    provider =
        new JsonMetadataProvider(
            new HopTwoWayPasswordEncoder(), metadataFolder.toString(), variables);
    hopGui = mock(HopGui.class, RETURNS_DEEP_STUBS);
    when(hopGui.getDisplay()).thenReturn(display);
    when(hopGui.getShell()).thenReturn(shell);
    when(hopGui.getVariables()).thenReturn(variables);
    when(hopGui.getLog()).thenReturn(new LogChannel("RunConfigurationPersistenceTest"));
  }

  @AfterEach
  void closeShell() {
    try {
      if (shell != null && !shell.isDisposed()) {
        shell.dispose();
      }
    } finally {
      if (security != null) {
        security.close();
      }
      if (perspective != null) {
        perspective.close();
      }
    }
  }

  @Test
  void pipelineSaveReopensWithProjectionEditsAfterBothExtractions() throws Exception {
    final var original = pipeline();
    original.getConfigurationVariables().addAll(legacyVariables());
    final var editor = open(original);
    edit(editor, WIDGET_SERVICE_NAME, "${SERVICE}");
    edit(editor, WIDGET_ENDPOINT, "https://${COLLECTOR}/otlp");

    editor.save(); // Pipeline editor extracts, then MetadataEditor extracts again.
    final var saved = provider.getSerializer(PipelineRunConfiguration.class).load("pipeline");
    assertVariables(
        saved.getConfigurationVariables(),
        new DescribedVariable("CUSTOM", "${UNRESOLVED}", "custom description"),
        new DescribedVariable("CUSTOM", "last custom", null),
        new DescribedVariable(OTEL_SERVICE_NAME, "${SERVICE}", "last service description"),
        new DescribedVariable(OTEL_SDK_DISABLED, "${DISABLED}", "activation expression"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "grpc", "first protocol"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "${PROTOCOL}", "last protocol"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_ENDPOINT, "https://${COLLECTOR}/otlp", null));

    final var reopened = open(saved);
    assertEquals("${SERVICE}", text(widget(reopened, WIDGET_SERVICE_NAME)));
    assertEquals("${DISABLED}", text(widget(reopened, WIDGET_ACTIVATION)));
    final var expected = snapshot(saved.getConfigurationVariables());
    reopened.getWidgetsContent(saved);
    reopened.getWidgetsContent(saved);
    assertEquals(expected, snapshot(saved.getConfigurationVariables()));
  }

  @Test
  void pipelineLatestTableThenProjectionEditWinsAcrossTabBoundaries() throws Exception {
    final var original = pipeline();
    original
        .getConfigurationVariables()
        .add(new DescribedVariable(OTEL_SERVICE_NAME, "old", "doc"));
    final var editor = open(original);
    edit(editor, WIDGET_SERVICE_NAME, "projection-first");
    selectTab(editor, 1);
    final var table = (TableView) field(editor, "wVariables");
    assertEquals("projection-first", table.table.getItem(0).getText(2));
    table.table.getItem(0).setText(2, "${TABLE_LAST}");
    table.table.getItem(0).setText(3, "table description");
    selectTab(editor, 0);
    assertEquals("${TABLE_LAST}", text(widget(editor, WIDGET_SERVICE_NAME)));
    editor.save();
    assertVariables(
        original.getConfigurationVariables(),
        new DescribedVariable(OTEL_SERVICE_NAME, "${TABLE_LAST}", "table description"));

    selectTab(editor, 1);
    table.table.getItem(0).setText(2, "table-first");
    selectTab(editor, 0);
    edit(editor, WIDGET_SERVICE_NAME, "projection-last");
    editor.save();
    assertVariables(
        provider
            .getSerializer(PipelineRunConfiguration.class)
            .load("pipeline")
            .getConfigurationVariables(),
        new DescribedVariable(OTEL_SERVICE_NAME, "projection-last", "table description"));
  }

  @Test
  void pipelineTableRemovalsAndDuplicatesSurviveSaveAndEngineRebuild() throws Exception {
    final var original = pipeline();
    original.getConfigurationVariables().addAll(legacyVariables());
    final var editor = open(original);
    edit(editor, WIDGET_SERVICE_NAME, "projection");
    selectTab(editor, 1);
    final var table = (TableView) field(editor, "wVariables");
    // Delete the projected service and both protocol overrides, then deliberately add duplicates.
    table.table.remove(new int[] {2, 4, 5});
    final var first = new TableItem(table.table, SWT.NONE);
    first.setText(new String[] {"", OTEL_SERVICE_NAME, "${FIRST}", "first table description"});
    final var last = new TableItem(table.table, SWT.NONE);
    last.setText(new String[] {"", OTEL_SERVICE_NAME, "${LAST}", "last table description"});
    // Save directly from the table tab, without an intervening selection event.
    editor.save();
    final var saved = provider.getSerializer(PipelineRunConfiguration.class).load("pipeline");
    assertVariables(
        saved.getConfigurationVariables(),
        new DescribedVariable("CUSTOM", "${UNRESOLVED}", "custom description"),
        new DescribedVariable("CUSTOM", "last custom", null),
        new DescribedVariable(OTEL_SDK_DISABLED, "${DISABLED}", "activation expression"),
        new DescribedVariable(OTEL_SERVICE_NAME, "${FIRST}", "first table description"),
        new DescribedVariable(OTEL_SERVICE_NAME, "${LAST}", "last table description"));
    final var expected = snapshot(saved.getConfigurationVariables());
    changeEngine(editor, "Hop remote pipeline engine");
    editor.save();
    assertEquals(expected, snapshot(original.getConfigurationVariables()));
    assertEquals("${LAST}", text(widget(editor, WIDGET_SERVICE_NAME)));
  }

  @ParameterizedTest
  @CsvSource({
    "otel-activation, OTEL_SDK_DISABLED, enabled, false, disabled, true, inherit",
    "otel-service-name, OTEL_SERVICE_NAME, ${SERVICE}, ${SERVICE}, changed, changed, ''",
    "otel-endpoint, OTEL_EXPORTER_OTLP_ENDPOINT, https://${HOST}, https://${HOST}, changed, changed, ''",
    "otel-protocol, OTEL_EXPORTER_OTLP_PROTOCOL, grpc, grpc, http/protobuf, http/protobuf, inherit",
    "otel-compression, OTEL_EXPORTER_OTLP_COMPRESSION, gzip, gzip, none, none, inherit"
  })
  void pipelineAddsChangesAndRemovesEveryOwnedKey(
      final String widgetId,
      final String key,
      final String first,
      final String firstValue,
      final String second,
      final String secondValue,
      final String inherit)
      throws Exception {
    final var original = pipeline();
    final var editor = open(original);
    edit(editor, widgetId, first);
    editor.save();
    assertVariables(
        original.getConfigurationVariables(), new DescribedVariable(key, firstValue, null));
    edit(editor, widgetId, second);
    editor.save();
    assertVariables(
        original.getConfigurationVariables(), new DescribedVariable(key, secondValue, null));
    edit(editor, widgetId, inherit);
    editor.save();
    assertTrue(original.getConfigurationVariables().isEmpty());
    assertTrue(
        provider
            .getSerializer(PipelineRunConfiguration.class)
            .load("pipeline")
            .getConfigurationVariables()
            .isEmpty());
  }

  @Test
  void pipelineRepeatedEngineSwitchesKeepTheWorkingVariables() throws Exception {
    final var original = pipeline();
    final var editor = open(original);
    edit(editor, WIDGET_SERVICE_NAME, "first");
    changeEngine(editor, "Hop remote pipeline engine");
    assertEquals("first", text(widget(editor, WIDGET_SERVICE_NAME)));
    edit(editor, WIDGET_SERVICE_NAME, "${LATEST}");
    changeEngine(editor, "Hop local pipeline engine");
    changeEngine(editor, "Hop remote pipeline engine");
    editor.save();
    assertVariables(
        original.getConfigurationVariables(),
        new DescribedVariable(OTEL_SERVICE_NAME, "${LATEST}", null));
  }

  @Test
  void workflowEngineSwitchCommitsTheCompleteWorkingListOnSaveAndReopen() throws Exception {
    final var original = workflow();
    original.getConfigurationVariables().addAll(legacyVariables());
    final var before = snapshot(original.getConfigurationVariables());
    final var editor = open(original);
    edit(editor, WIDGET_SERVICE_NAME, "first");
    changeEngine(editor, "Hop remote workflow engine");
    assertEquals("first", text(widget(editor, WIDGET_SERVICE_NAME)));
    edit(editor, WIDGET_SERVICE_NAME, "${LATEST}");
    edit(editor, WIDGET_ACTIVATION, ACTIVATION_ENABLED);
    changeEngine(editor, "Hop local workflow engine");
    changeEngine(editor, "Hop remote workflow engine");
    assertEquals(
        before,
        snapshot(original.getConfigurationVariables()),
        "switching must not mutate the original");
    editor.save();

    final var saved = provider.getSerializer(WorkflowRunConfiguration.class).load("workflow");
    assertVariables(
        saved.getConfigurationVariables(),
        new DescribedVariable("CUSTOM", "${UNRESOLVED}", "custom description"),
        new DescribedVariable("CUSTOM", "last custom", null),
        new DescribedVariable(OTEL_SERVICE_NAME, "${LATEST}", "last service description"),
        new DescribedVariable(OTEL_SDK_DISABLED, "false", "activation expression"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "grpc", "first protocol"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "${PROTOCOL}", "last protocol"));
    final var reopened = open(saved);
    assertEquals("${LATEST}", text(widget(reopened, WIDGET_SERVICE_NAME)));
    final var expected = snapshot(saved.getConfigurationVariables());
    reopened.getWidgetsContent(saved);
    reopened.getWidgetsContent(saved);
    assertEquals(expected, snapshot(saved.getConfigurationVariables()));
  }

  @ParameterizedTest
  @CsvSource({
    "otel-activation, OTEL_SDK_DISABLED, enabled, false, disabled, true, inherit",
    "otel-service-name, OTEL_SERVICE_NAME, ${SERVICE}, ${SERVICE}, changed, changed, ''",
    "otel-endpoint, OTEL_EXPORTER_OTLP_ENDPOINT, https://${HOST}, https://${HOST}, changed, changed, ''",
    "otel-protocol, OTEL_EXPORTER_OTLP_PROTOCOL, grpc, grpc, http/protobuf, http/protobuf, inherit",
    "otel-compression, OTEL_EXPORTER_OTLP_COMPRESSION, gzip, gzip, none, none, inherit"
  })
  void workflowAddsChangesAndRemovesEveryOwnedKeyAcrossEngineSwitches(
      final String widgetId,
      final String key,
      final String first,
      final String firstValue,
      final String second,
      final String secondValue,
      final String inherit)
      throws Exception {
    final var original = workflow();
    final var editor = open(original);
    edit(editor, widgetId, first);
    changeEngine(editor, "Hop remote workflow engine");
    editor.save();
    assertVariables(
        original.getConfigurationVariables(), new DescribedVariable(key, firstValue, null));
    edit(editor, widgetId, second);
    changeEngine(editor, "Hop local workflow engine");
    editor.save();
    assertVariables(
        original.getConfigurationVariables(), new DescribedVariable(key, secondValue, null));
    edit(editor, widgetId, inherit);
    changeEngine(editor, "Hop remote workflow engine");
    editor.save();
    assertTrue(
        provider
            .getSerializer(WorkflowRunConfiguration.class)
            .load("workflow")
            .getConfigurationVariables()
            .isEmpty());
  }

  @Test
  void applyingTheProjectionTwiceDoesNotConsumeItsEdits() {
    final var editor = open(pipeline());
    edit(editor, WIDGET_SERVICE_NAME, "  ${SERVICE}  ");
    edit(editor, WIDGET_ACTIVATION, "${DISABLED}");
    final var projection =
        (OpenTelemetryRunConfigurationWidgets) field(editor, "openTelemetryWidgets");
    final var first = new ArrayList<DescribedVariable>();
    final var second = new ArrayList<DescribedVariable>();
    projection.apply(first);
    projection.apply(second);
    assertEquals(snapshot(first), snapshot(second));
    projection.apply(first);
    assertEquals(snapshot(second), snapshot(first));
    assertEquals(2, first.size());
    assertTrue(
        first.stream()
            .anyMatch(
                v ->
                    OTEL_SERVICE_NAME.equals(v.getName())
                        && "  ${SERVICE}  ".equals(v.getValue())));
    assertTrue(
        first.stream()
            .anyMatch(
                v -> OTEL_SDK_DISABLED.equals(v.getName()) && "${DISABLED}".equals(v.getValue())));
  }

  @Test
  void untouchedLegacyVariablesAndBlankConfigurationsAreNotCanonicalized() {
    final var pipeline = pipeline();
    final var workflow = workflow();
    pipeline.getConfigurationVariables().addAll(legacyVariables());
    workflow.getConfigurationVariables().addAll(legacyVariables());
    final var expected = snapshot(legacyVariables());
    final var pipelineEditor = open(pipeline);
    final var workflowEditor = open(workflow);
    pipelineEditor.getWidgetsContent(pipeline);
    pipelineEditor.getWidgetsContent(pipeline);
    workflowEditor.getWidgetsContent(workflow);
    workflowEditor.getWidgetsContent(workflow);
    assertEquals(expected, snapshot(pipeline.getConfigurationVariables()));
    assertEquals(expected, snapshot(workflow.getConfigurationVariables()));

    final var blankPipeline = pipeline();
    final var blankWorkflow = workflow();
    open(blankPipeline).getWidgetsContent(blankPipeline);
    open(blankWorkflow).getWidgetsContent(blankWorkflow);
    assertTrue(blankPipeline.getConfigurationVariables().isEmpty());
    assertTrue(blankWorkflow.getConfigurationVariables().isEmpty());
  }

  @Test
  void closingWithoutSavingDoesNotPersistProjectionOrEngineSwitchEdits() throws Exception {
    final var pipeline = pipeline();
    final var workflow = workflow();
    pipeline.getConfigurationVariables().addAll(legacyVariables());
    workflow.getConfigurationVariables().addAll(legacyVariables());
    final var expected = snapshot(legacyVariables());
    final var pipelineEditor = open(pipeline);
    final var workflowEditor = open(workflow);
    edit(pipelineEditor, WIDGET_SERVICE_NAME, "cancelled pipeline");
    selectTab(pipelineEditor, 1);
    selectTab(pipelineEditor, 0);
    changeEngine(pipelineEditor, "Hop remote pipeline engine");
    edit(workflowEditor, WIDGET_SERVICE_NAME, "cancelled workflow");
    changeEngine(workflowEditor, "Hop remote workflow engine");
    shell.dispose();
    assertEquals(expected, snapshot(pipeline.getConfigurationVariables()));
    assertEquals(expected, snapshot(workflow.getConfigurationVariables()));
    assertFalse(provider.getSerializer(PipelineRunConfiguration.class).exists("pipeline"));
    assertFalse(provider.getSerializer(WorkflowRunConfiguration.class).exists("workflow"));
  }

  private PipelineRunConfigurationEditor open(final PipelineRunConfiguration configuration) {
    final var editor =
        new PipelineRunConfigurationEditor(
            hopGui, manager(PipelineRunConfiguration.class), configuration);
    editor.createControl(parent());
    return editor;
  }

  private WorkflowRunConfigurationEditor open(final WorkflowRunConfiguration configuration) {
    final var editor =
        new WorkflowRunConfigurationEditor(
            hopGui, manager(WorkflowRunConfiguration.class), configuration);
    editor.createControl(parent());
    return editor;
  }

  private Composite parent() {
    final var parent = new Composite(shell, SWT.NONE);
    parent.setLayout(new FormLayout());
    return parent;
  }

  private <T extends IHopMetadata> MetadataManager<T> manager(final Class<T> type) {
    return new MetadataManager<>(variables, provider, type, shell);
  }

  private static PipelineRunConfiguration pipeline() {
    final var configuration = new PipelineRunConfiguration();
    configuration.setName("pipeline");
    final var engine = new LocalPipelineRunConfiguration();
    engine.setEnginePluginId("Local");
    engine.setEnginePluginName("Hop local pipeline engine");
    configuration.setEngineRunConfiguration(engine);
    return configuration;
  }

  private static WorkflowRunConfiguration workflow() {
    final var configuration = new WorkflowRunConfiguration();
    configuration.setName("workflow");
    final var engine = new LocalWorkflowRunConfiguration();
    engine.setEnginePluginId("Local");
    engine.setEnginePluginName("Hop local workflow engine");
    configuration.setEngineRunConfiguration(engine);
    return configuration;
  }

  private static List<DescribedVariable> legacyVariables() {
    return List.of(
        new DescribedVariable("CUSTOM", "${UNRESOLVED}", "custom description"),
        new DescribedVariable("CUSTOM", "last custom", null),
        new DescribedVariable(OTEL_SERVICE_NAME, "first", "first service description"),
        new DescribedVariable(OTEL_SERVICE_NAME, "last", "last service description"),
        new DescribedVariable(OTEL_SDK_DISABLED, "${DISABLED}", "activation expression"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "grpc", "first protocol"),
        new DescribedVariable(OTEL_EXPORTER_OTLP_PROTOCOL, "${PROTOCOL}", "last protocol"));
  }

  private static void selectTab(final PipelineRunConfigurationEditor editor, final int index) {
    final var table = (TableView) field(editor, "wVariables");
    Composite ancestor = table.getParent();
    while (!(ancestor instanceof CTabFolder)) {
      ancestor = ancestor.getParent();
    }
    final var folder = (CTabFolder) ancestor;
    folder.setSelection(index);
    folder.notifyListeners(SWT.Selection, new Event());
  }

  private static void changeEngine(final MetadataEditor<?> editor, final String name) {
    ((ComboVar) field(editor, "wPluginType")).setText(name);
  }

  private static Control widget(final MetadataEditor<?> editor, final String id) {
    final var projection = field(editor, "openTelemetryWidgets");
    final var widgets = (GuiCompositeWidgets) field(projection, "otelWidgets");
    final var widget = widgets.getWidgetsMap().get(id);
    assertNotNull(widget, "standard widget registration missing: " + id);
    return widget;
  }

  private static void edit(final MetadataEditor<?> editor, final String id, final String value) {
    final var control = widget(editor, id);
    if (control instanceof TextVar text) {
      text.setText(value);
    } else if (control instanceof ComboVar combo) {
      combo.setText(value);
    } else if (control instanceof Combo combo) {
      combo.setText(value);
    } else {
      ((Text) control).setText(value);
    }
  }

  private static String text(final Control control) {
    if (control instanceof TextVar text) {
      return text.getText();
    } else if (control instanceof ComboVar combo) {
      return combo.getText();
    } else if (control instanceof Combo combo) {
      return combo.getText();
    }
    return ((Text) control).getText();
  }

  private static Object field(final Object object, final String name) {
    try {
      final Field field = object.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(object);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static void assertVariables(
      final List<DescribedVariable> actual, final DescribedVariable... expected) {
    assertEquals(snapshot(List.of(expected)), snapshot(actual));
  }

  private static List<List<String>> snapshot(final List<DescribedVariable> variables) {
    // DescribedVariable.equals() compares names only; assert values, descriptions and order too.
    return variables.stream()
        .map(v -> Arrays.asList(v.getName(), v.getValue(), v.getDescription()))
        .toList();
  }
}
