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

package org.apache.hop.pipeline.transforms.languagemodelchat;

import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ui.i18nUtil.i18n;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.AiPluginClasses;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.OllamaThink;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.MetaSelectionLine;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;

/**
 * Dialog for the LanguageModelChat transform, built on annotated {@link GuiCompositeWidgets} with
 * Prompt / Connection / Output tabs. Numeric provider options cannot be annotated (the widgets
 * framework reads back Strings only), so they live in extra groups merged into the Connection and
 * Output tabs. The numeric rows are rebuilt on every provider switch — the edited texts stay in the
 * dialog until OK, so Cancel leaves the meta untouched — and the container is re-anchored below the
 * selected provider's last annotated widget.
 */
public class LanguageModelChatDialog extends BaseTransformDialog {

  private static final String MODEL_COMBO_LOADER_CLASS = "org.apache.hop.ai.ui.AiModelComboLoader";

  private static final String[] PROVIDER_PREFIXES = {
    LanguageModelChatMeta.WIDGET_PREFIX_OPEN_AI,
    LanguageModelChatMeta.WIDGET_PREFIX_ANTHROPIC,
    LanguageModelChatMeta.WIDGET_PREFIX_OLLAMA,
    LanguageModelChatMeta.WIDGET_PREFIX_MISTRAL,
    LanguageModelChatMeta.WIDGET_PREFIX_HUGGING_FACE
  };

  private final LanguageModelChatMeta input;
  private GuiCompositeWidgets widgets;
  private boolean loading;

  /** One numeric option row on screen: its key, control and label. */
  private record NumericField(String key, Text control, String label) {}

  private Composite connectionTabContent;
  private Composite connectionNumericsContainer;
  private final List<NumericField> connectionNumerics = new ArrayList<>();
  private ModelType numericsProvider;
  private Composite outputTabContent;
  private Composite outputNumericsContainer;
  private final List<NumericField> outputNumerics = new ArrayList<>();

  /** How to write and validate each numeric option, keyed like {@link NumericField#key()}. */
  private final Map<String, Consumer<String>> numericSetters = new HashMap<>();

  private final Map<String, String> numericLabels = new HashMap<>();
  private final Map<String, Boolean> numericInteger = new HashMap<>();

  /**
   * The edited numeric texts, keyed like {@link NumericField#key()}. They stay in the dialog until
   * OK writes them to the meta, so Cancel and provider switches leave the meta untouched.
   */
  private final Map<String, String> numericTexts = new HashMap<>();

  public LanguageModelChatDialog(
      Shell parent,
      IVariables variables,
      LanguageModelChatMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(i18n("LanguageModelChatDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;

    // Transforms saved before the think option existed load it as null; they showed DEFAULT.
    if (input.getOllamaThink() == null) {
      input.setOllamaThink(OllamaThink.DEFAULT);
    }

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            LanguageModelChatMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input,
            w -> {
              widgets = w;
              // Extra groups merge into annotated tabs by group key, and GuiElements stores the
              // translated label as that key — so register with the translated tab label.
              w.registerExtraGroup(
                  tabLabel(LanguageModelChatMeta.TAB_CONNECTION),
                  "0400",
                  null,
                  this::buildConnectionNumerics);
              w.registerExtraGroup(
                  tabLabel(LanguageModelChatMeta.TAB_OUTPUT),
                  "0700",
                  null,
                  this::buildOutputNumerics);
            });
    widgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            if (loading) {
              return;
            }
            input.setChanged();
            if (LanguageModelChatMeta.WIDGET_MODEL_TYPE.equals(widgetId)
                || LanguageModelChatMeta.WIDGET_OPEN_AI_USE_PROXY.equals(widgetId)) {
              updateProviderVisibility();
            }
            if (LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE.equals(widgetId)
                || LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON.equals(widgetId)
                || LanguageModelChatMeta.WIDGET_FILE_FIELD.equals(widgetId)) {
              updatePromptWidgetStates();
            }
          }
        });

    populateCombos();
    updateProviderVisibility();
    updatePromptWidgetStates();
    anchorOutputNumerics();
    attachModelList();
    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  /** The translated tab label, which is the group key annotated tabs are merged on. */
  private static String tabLabel(String i18nKey) {
    return TranslateUtil.translate(i18nKey, LanguageModelChatMeta.class);
  }

  /**
   * Field names for the input field and file field combos, and the model type descriptions with the
   * current code selected.
   */
  private void populateCombos() {
    try {
      IRowMeta fields = pipelineMeta.getPrevTransformFields(variables, transformName);
      String[] names = fields == null ? new String[0] : fields.getFieldNames();
      widgets.setComboValues(LanguageModelChatMeta.WIDGET_INPUT_FIELD, names);
      widgets.setComboValues(LanguageModelChatMeta.WIDGET_FILE_FIELD, names);
    } catch (Exception e) {
      LogChannel.UI.logError("Error getting source fields", e);
    }
    // The combo lists descriptions while the meta stores the code: show the description.
    Control modelTypeControl = widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
    String description = ModelType.fromCodeOrDescription(input.getModelType()).description();
    if (modelTypeControl instanceof ComboVar comboVar) {
      comboVar.setText(description);
    } else if (modelTypeControl instanceof Combo combo) {
      combo.setText(description);
    }
  }

  /**
   * The prompt template replaces the input field as the prompt source, so a non-blank template
   * disables the input field widgets. Chat JSON input conflicts with a template and with a file
   * field, so either disables the chat JSON box, and a ticked box disables both while they are
   * empty. Disabled widgets keep their values: OK writes back every widget, enabled or not.
   */
  private void updatePromptWidgetStates() {
    Map<String, Control> map = widgets.getWidgetsMap();
    Control template = map.get(LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE);
    boolean templateSet = isNotBlank(textOf(template));
    Control fileField = map.get(LanguageModelChatMeta.WIDGET_FILE_FIELD);
    boolean fileFieldSet = isNotBlank(textOf(fileField));
    Control chatJson = map.get(LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON);
    boolean chatJsonSet = chatJson instanceof Button button && button.getSelection();
    setEnabledRecursively(map.get(LanguageModelChatMeta.WIDGET_INPUT_FIELD), !templateSet);
    setEnabledRecursively(chatJson, !templateSet && !fileFieldSet);
    setEnabledRecursively(map.get(LanguageModelChatMeta.WIDGET_RESOLVE_PLACEHOLDERS), !templateSet);
    setEnabledRecursively(template, templateSet || !chatJsonSet);
    setEnabledRecursively(fileField, fileFieldSet || !chatJsonSet);
    setEnabledRecursively(map.get(LanguageModelChatMeta.WIDGET_FILE_USAGE), !chatJsonSet);
  }

  private static String textOf(Control control) {
    if (control instanceof TextVar textVar) {
      return textVar.getText();
    }
    if (control instanceof ComboVar comboVar) {
      return comboVar.getText();
    }
    if (control instanceof Combo combo) {
      return combo.getText();
    }
    if (control instanceof Text text) {
      return text.getText();
    }
    return null;
  }

  /** SWT does not propagate enablement to children, so walk the tree. */
  private static void setEnabledRecursively(Control control, boolean enabled) {
    if (control == null || control.isDisposed()) {
      return;
    }
    control.setEnabled(enabled);
    if (control instanceof Composite composite) {
      for (Control child : composite.getChildren()) {
        setEnabledRecursively(child, enabled);
      }
    }
  }

  /** Show only the selected provider's annotated widgets and rebuild its numeric rows. */
  private void updateProviderVisibility() {
    ModelType selected = selectedModelType();
    String prefix = prefixOf(selected);
    Set<String> hidden = new HashSet<>();
    for (String id : widgets.getWidgetsMap().keySet()) {
      if (isProviderWidget(id) && !id.startsWith(prefix)) {
        hidden.add(id);
      }
    }
    // The proxy host and port only make sense with "Use proxy" ticked, as on main.
    if (selected == ModelType.OPEN_AI && !useProxySelected()) {
      hidden.add(LanguageModelChatMeta.WIDGET_OPEN_AI_PROXY_HOST);
    }
    widgets.setWidgetsHidden(input, hidden);
    rebuildConnectionNumerics();
  }

  private boolean useProxySelected() {
    Control control = widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_OPEN_AI_USE_PROXY);
    return control instanceof Button button && button.getSelection();
  }

  private String modelTypeText() {
    Control control = widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
    if (control instanceof ComboVar comboVar) {
      return comboVar.getText();
    }
    if (control instanceof Combo combo) {
      return combo.getText();
    }
    return null;
  }

  private ModelType selectedModelType() {
    String text = modelTypeText();
    // The meta still holds the previous value until OK writes the widgets back.
    return ModelType.fromCodeOrDescription(text != null ? text : input.getModelType());
  }

  private static String prefixOf(ModelType type) {
    return switch (type) {
      case OPEN_AI -> LanguageModelChatMeta.WIDGET_PREFIX_OPEN_AI;
      case ANTHROPIC -> LanguageModelChatMeta.WIDGET_PREFIX_ANTHROPIC;
      case OLLAMA -> LanguageModelChatMeta.WIDGET_PREFIX_OLLAMA;
      case MISTRAL -> LanguageModelChatMeta.WIDGET_PREFIX_MISTRAL;
      case HUGGING_FACE -> LanguageModelChatMeta.WIDGET_PREFIX_HUGGING_FACE;
    };
  }

  /** The last annotated widget of the provider, in tab order; the numerics anchor below it. */
  private static String lastAnnotatedWidgetId(ModelType type) {
    return switch (type) {
      case OPEN_AI -> LanguageModelChatMeta.WIDGET_PREFIX_OPEN_AI + "logResponses";
      case ANTHROPIC -> LanguageModelChatMeta.WIDGET_PREFIX_ANTHROPIC + "logResponses";
      case OLLAMA -> LanguageModelChatMeta.WIDGET_PREFIX_OLLAMA + "think";
      case MISTRAL -> LanguageModelChatMeta.WIDGET_PREFIX_MISTRAL + "logResponses";
      case HUGGING_FACE -> LanguageModelChatMeta.WIDGET_PREFIX_HUGGING_FACE + "waitForModel";
    };
  }

  private static boolean isProviderWidget(String id) {
    for (String prefix : PROVIDER_PREFIXES) {
      if (id.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Fill the Model list with the models of the selected AI provider. That code lives in the AI
   * plugin, which this transform does not depend on; without it the field is plain text.
   */
  private void attachModelList() {
    Control model = widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_NAME);
    Control provider = widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_AI_PROVIDER);
    if (model == null || !(provider instanceof MetaSelectionLine<?> line)) {
      return;
    }
    Supplier<String> providerName = line::getText;
    try {
      AiPluginClasses.load(MODEL_COMBO_LOADER_CLASS)
          .getMethod(
              "attach", Control.class, Supplier.class, IVariables.class, IHopMetadataProvider.class)
          .invoke(null, model, providerName, variables, metadataProvider);
    } catch (ClassNotFoundException e) {
      // No AI plugin: no provider to list models for.
    } catch (Exception e) {
      LogChannel.UI.logError("Unable to list the models of the AI provider", e);
    }
  }

  // -------------------------------------------------------------------------------------------
  // Numeric options (extra groups)
  // -------------------------------------------------------------------------------------------

  private void buildConnectionNumerics(Composite parent) {
    connectionTabContent = parent;
    connectionNumericsContainer = new Composite(parent, SWT.NONE);
    connectionNumericsContainer.setLayout(new FormLayout());
    PropsUi.setLook(connectionNumericsContainer);
    // Placeholder attachment only: rows are built and the container anchored after
    // addScrolledComposite returns, so no layout calls run inside the framework's layout pass.
    FormData fd = new FormData();
    fd.left = new FormAttachment(0, 0);
    fd.right = new FormAttachment(100, 0);
    fd.top = new FormAttachment(0, PropsUi.getMargin());
    connectionNumericsContainer.setLayoutData(fd);
  }

  /**
   * Keep the edited texts of the rows on screen, then rebuild them for the selected provider and
   * re-anchor the container below that provider's last annotated widget. The edits stay in the
   * dialog until OK; the loading guard keeps the rebuild itself from marking the transform changed.
   */
  private void rebuildConnectionNumerics() {
    if (connectionNumericsContainer == null || connectionNumericsContainer.isDisposed()) {
      return;
    }
    boolean wasLoading = loading;
    loading = true;
    try {
      stashCurrentNumerics();
      buildConnectionRows(selectedModelType());
      anchorConnectionNumerics();
    } finally {
      loading = wasLoading;
    }
  }

  /** Save the texts of the rows on screen into {@link #numericTexts}. */
  private void stashCurrentNumerics() {
    for (NumericField field : connectionNumerics) {
      numericTexts.put(field.key(), field.control().getText());
    }
    for (NumericField field : outputNumerics) {
      numericTexts.put(field.key(), field.control().getText());
    }
  }

  private void buildConnectionRows(ModelType type) {
    for (Control child : connectionNumericsContainer.getChildren()) {
      child.dispose();
    }
    connectionNumerics.clear();
    numericsProvider = type;
    buildProviderNumerics(type, connectionNumericsContainer);
  }

  private void anchorConnectionNumerics() {
    Control anchor = widgets.getWidgetsMap().get(lastAnnotatedWidgetId(numericsProvider));
    FormData fd = new FormData();
    fd.left = new FormAttachment(0, 0);
    fd.right = new FormAttachment(100, 0);
    // No isVisible() check here: SWT reports every control of an unselected CTabItem as
    // invisible, and the dialog opens on the Prompt tab. The anchor is the selected provider's
    // last widget, which setWidgetsHidden never collapses.
    fd.top =
        anchor != null && !anchor.isDisposed()
            ? new FormAttachment(anchor, PropsUi.getMargin())
            : new FormAttachment(0, PropsUi.getMargin());
    connectionNumericsContainer.setLayoutData(fd);
    refreshLayout(connectionTabContent);
  }

  private void buildOutputNumerics(Composite parent) {
    outputTabContent = parent;
    Composite container = new Composite(parent, SWT.NONE);
    container.setLayout(new FormLayout());
    PropsUi.setLook(container);
    addNumericRow(
        container,
        null,
        null,
        "Parallelism",
        outputNumerics,
        true,
        () -> String.valueOf(input.getParallelism()),
        v -> input.setParallelism(Const.toInt(v == null ? "" : v.trim(), 1)));
    FormData fd = new FormData();
    fd.left = new FormAttachment(0, 0);
    fd.right = new FormAttachment(100, 0);
    fd.top = new FormAttachment(0, PropsUi.getMargin());
    container.setLayoutData(fd);
    outputNumericsContainer = container;
  }

  /** Anchor the output numerics below the last annotated Output row; runs after open()'s layout. */
  private void anchorOutputNumerics() {
    if (outputNumericsContainer == null || outputNumericsContainer.isDisposed()) {
      return;
    }
    // Annotations without an explicit id are keyed by field name in the widgets map.
    Control anchor = widgets.getWidgetsMap().get("mockOutputValue");
    FormData fd = new FormData();
    fd.left = new FormAttachment(0, 0);
    fd.right = new FormAttachment(100, 0);
    // No isVisible() check here: SWT reports every control of an unselected CTabItem as
    // invisible, and the dialog opens on the Prompt tab. The anchor is the selected provider's
    // last widget, which setWidgetsHidden never collapses.
    fd.top =
        anchor != null && !anchor.isDisposed()
            ? new FormAttachment(anchor, PropsUi.getMargin())
            : new FormAttachment(0, PropsUi.getMargin());
    outputNumericsContainer.setLayoutData(fd);
    refreshLayout(outputTabContent);
  }

  private void refreshLayout(Composite tabContent) {
    if (tabContent != null && !tabContent.isDisposed()) {
      GuiCompositeWidgets.updateScrolledMinSize(tabContent);
      tabContent.layout(true, true);
    }
    if (shell != null && !shell.isDisposed()) {
      shell.layout(true, true);
    }
  }

  private List<NumericField> buildProviderNumerics(ModelType type, Composite section) {
    List<NumericField> fields = connectionNumerics;
    Control last = null;
    switch (type) {
      case OPEN_AI -> {
        last =
            addNumericRow(
                section,
                last,
                type,
                "Temperature",
                fields,
                false,
                () -> text(input.getOpenAiTemperature()),
                v -> input.setOpenAiTemperature(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopP",
                fields,
                false,
                () -> text(input.getOpenAiTopP()),
                v -> input.setOpenAiTopP(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxTokens",
                fields,
                true,
                () -> text(input.getOpenAiMaxTokens()),
                v -> input.setOpenAiMaxTokens(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "PresencePenalty",
                fields,
                false,
                () -> text(input.getOpenAiPresencePenalty()),
                v -> input.setOpenAiPresencePenalty(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "FrequencyPenalty",
                fields,
                false,
                () -> text(input.getOpenAiFrequencyPenalty()),
                v -> input.setOpenAiFrequencyPenalty(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Seed",
                fields,
                true,
                () -> text(input.getOpenAiSeed()),
                v -> input.setOpenAiSeed(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Timeout",
                fields,
                true,
                () -> text(input.getOpenAiTimeout()),
                v -> input.setOpenAiTimeout(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxRetries",
                fields,
                true,
                () -> text(input.getOpenAiMaxRetries()),
                v -> input.setOpenAiMaxRetries(integerOrNull(v)));
        if (useProxySelected()) {
          last =
              addNumericRow(
                  section,
                  last,
                  type,
                  "ProxyPort",
                  fields,
                  true,
                  () -> text(input.getOpenAiProxyPort()),
                  v -> input.setOpenAiProxyPort(integerOrNull(v)));
        }
      }
      case ANTHROPIC -> {
        last =
            addNumericRow(
                section,
                last,
                type,
                "Temperature",
                fields,
                false,
                () -> text(input.getAnthropicTemperature()),
                v -> input.setAnthropicTemperature(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopP",
                fields,
                false,
                () -> text(input.getAnthropicTopP()),
                v -> input.setAnthropicTopP(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopK",
                fields,
                true,
                () -> text(input.getAnthropicTopK()),
                v -> input.setAnthropicTopK(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxTokens",
                fields,
                true,
                () -> text(input.getAnthropicMaxTokens()),
                v -> input.setAnthropicMaxTokens(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Timeout",
                fields,
                true,
                () -> text(input.getAnthropicTimeout()),
                v -> input.setAnthropicTimeout(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxRetries",
                fields,
                true,
                () -> text(input.getAnthropicMaxRetries()),
                v -> input.setAnthropicMaxRetries(integerOrNull(v)));
      }
      case OLLAMA -> {
        last =
            addNumericRow(
                section,
                last,
                type,
                "Temperature",
                fields,
                false,
                () -> text(input.getOllamaTemperature()),
                v -> input.setOllamaTemperature(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopK",
                fields,
                true,
                () -> text(input.getOllamaTopK()),
                v -> input.setOllamaTopK(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopP",
                fields,
                false,
                () -> text(input.getOllamaTopP()),
                v -> input.setOllamaTopP(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "RepeatPenalty",
                fields,
                false,
                () -> text(input.getOllamaRepeatPenalty()),
                v -> input.setOllamaRepeatPenalty(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Seed",
                fields,
                true,
                () -> text(input.getOllamaSeed()),
                v -> input.setOllamaSeed(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "NumPredict",
                fields,
                true,
                () -> text(input.getOllamaNumPredict()),
                v -> input.setOllamaNumPredict(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "NumCtx",
                fields,
                true,
                () -> text(input.getOllamaNumCtx()),
                v -> input.setOllamaNumCtx(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Timeout",
                fields,
                true,
                () -> text(input.getOllamaTimeout()),
                v -> input.setOllamaTimeout(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxRetries",
                fields,
                true,
                () -> text(input.getOllamaMaxRetries()),
                v -> input.setOllamaMaxRetries(integerOrNull(v)));
      }
      case MISTRAL -> {
        last =
            addNumericRow(
                section,
                last,
                type,
                "Temperature",
                fields,
                false,
                () -> text(input.getMistralTemperature()),
                v -> input.setMistralTemperature(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "TopP",
                fields,
                false,
                () -> text(input.getMistralTopP()),
                v -> input.setMistralTopP(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxTokens",
                fields,
                true,
                () -> text(input.getMistralMaxTokens()),
                v -> input.setMistralMaxTokens(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Seed",
                fields,
                true,
                () -> text(input.getMistralRandomSeed()),
                v -> input.setMistralRandomSeed(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Timeout",
                fields,
                true,
                () -> text(input.getMistralTimeout()),
                v -> input.setMistralTimeout(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxRetries",
                fields,
                true,
                () -> text(input.getMistralMaxRetries()),
                v -> input.setMistralMaxRetries(integerOrNull(v)));
      }
      case HUGGING_FACE -> {
        last =
            addNumericRow(
                section,
                last,
                type,
                "Temperature",
                fields,
                false,
                () -> text(input.getHuggingFaceTemperature()),
                v -> input.setHuggingFaceTemperature(doubleOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "MaxNewTokens",
                fields,
                true,
                () -> text(input.getHuggingFaceMaxNewTokens()),
                v -> input.setHuggingFaceMaxNewTokens(integerOrNull(v)));
        last =
            addNumericRow(
                section,
                last,
                type,
                "Timeout",
                fields,
                true,
                () -> text(input.getHuggingFaceTimeout()),
                v -> input.setHuggingFaceTimeout(integerOrNull(v)));
      }
    }
    return fields;
  }

  /**
   * Adds one label + text row. The row shows the edited text when there is one, otherwise the meta
   * value; OK writes the edited texts to the meta. {@code integer} tells OK how to validate.
   */
  private Control addNumericRow(
      Composite parent,
      Control last,
      ModelType type,
      String suffix,
      List<NumericField> fields,
      boolean integer,
      Supplier<String> getter,
      Consumer<String> setter) {
    PropsUi props = PropsUi.getInstance();
    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin();

    String fieldKey = (type == null ? "output" : type.name()) + "." + suffix;
    String labelKey =
        type == null
            ? "LanguageModelChatDialog." + suffix + ".Label"
            : "LanguageModelChatDialog." + type.name() + "." + suffix + ".Label";
    String labelText = i18n(labelKey);
    numericSetters.putIfAbsent(fieldKey, setter);
    numericLabels.putIfAbsent(fieldKey, labelText);
    numericInteger.putIfAbsent(fieldKey, integer);

    Label label = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(label);
    label.setText(labelText);
    label.setToolTipText(i18n(labelKey.replace(".Label", ".Tooltip")));
    FormData fdLabel = new FormData();
    fdLabel.top = last == null ? new FormAttachment(0, margin) : new FormAttachment(last, margin);
    fdLabel.left = new FormAttachment(0, 0);
    fdLabel.right = new FormAttachment(middle, -margin);
    label.setLayoutData(fdLabel);

    Text text = new Text(parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(text);
    text.addModifyListener(
        e -> {
          if (!loading) {
            input.setChanged();
          }
        });
    FormData fdText = new FormData();
    fdText.top = new FormAttachment(label, 0, SWT.CENTER);
    fdText.left = new FormAttachment(middle, 0);
    fdText.right = new FormAttachment(100, 0);
    text.setLayoutData(fdText);
    text.setText(numericTexts.getOrDefault(fieldKey, getter.get()));

    fields.add(new NumericField(fieldKey, text, labelText));
    return text;
  }

  private static String text(Object value) {
    return value == null ? "" : value.toString();
  }

  private static Double doubleOrNull(String value) {
    String trimmed = value == null ? null : value.trim();
    if (Utils.isEmpty(trimmed)) {
      return null;
    }
    try {
      return Double.parseDouble(trimmed);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  private static Integer integerOrNull(String value) {
    String trimmed = value == null ? null : value.trim();
    if (Utils.isEmpty(trimmed)) {
      return null;
    }
    try {
      return Integer.parseInt(trimmed);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  // -------------------------------------------------------------------------------------------

  /** The invalid numeric texts, as "label = 'text'" lines; empty when every text parses. */
  private List<String> invalidNumericTexts() {
    List<String> invalid = new ArrayList<>();
    for (Map.Entry<String, String> entry : numericTexts.entrySet()) {
      String value = entry.getValue() == null ? "" : entry.getValue().trim();
      if (value.isEmpty()) {
        continue;
      }
      try {
        if (numericInteger.getOrDefault(entry.getKey(), false)) {
          Integer.parseInt(value);
        } else {
          Double.parseDouble(value);
        }
      } catch (NumberFormatException e) {
        invalid.add(numericLabels.get(entry.getKey()) + " = '" + entry.getValue() + "'");
      }
    }
    return invalid;
  }

  private void showError(String message) {
    // Async: OK runs inside the button listener on the UI thread; opening the box synchronously
    // would block that thread until the box is dismissed.
    shell
        .getDisplay()
        .asyncExec(
            () ->
                new ErrorDialog(
                    shell, i18n("LanguageModelChatDialog.Error.Title"), message, (Exception) null));
  }

  private void ok() {
    if (Utils.isEmpty(wTransformName.getText())) {
      return;
    }
    stashCurrentNumerics();
    String modelTypeText = modelTypeText();
    ModelType modelType = ModelType.parseOrNull(modelTypeText);
    if (modelType == null) {
      showError(i18n("LanguageModelChatDialog.Error.ModelType", String.valueOf(modelTypeText)));
      return;
    }
    List<String> invalid = invalidNumericTexts();
    if (!invalid.isEmpty()) {
      showError(i18n("LanguageModelChatDialog.Error.Numeric", String.join(", ", invalid)));
      return;
    }
    widgets.getWidgetsContents(input, LanguageModelChatMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    // The model type combo lists descriptions; store the code as before.
    input.setModelType(modelType.code());
    for (Map.Entry<String, String> entry : numericTexts.entrySet()) {
      Consumer<String> setter = numericSetters.get(entry.getKey());
      if (setter != null) {
        setter.accept(entry.getValue());
      }
    }
    transformName = wTransformName.getText();
    input.setChanged();
    dispose();
  }

  private void cancel() {
    transformName = null;
    input.setChanged(changed);
    dispose();
  }
}
