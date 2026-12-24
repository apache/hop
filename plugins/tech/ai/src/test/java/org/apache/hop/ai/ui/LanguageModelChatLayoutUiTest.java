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

package org.apache.hop.ai.ui;

import static org.apache.hop.ai.testing.ModelListUiSupport.findAll;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerAiProviderTypes;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerGuiWidgets;
import static org.apache.hop.ai.testing.ModelListUiSupport.runOnUi;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.FileUsage;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatDialog;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The laid-out Language Model Chat dialog: no control may cover another in any tab, initially and
 * after every provider switch, and the Model API combo must list the provider descriptions. Tabs
 * are selected before measuring: an unselected CTabItem reports degenerate bounds, which would make
 * an overlap check vacuous.
 */
@Tag("uitest")
class LanguageModelChatLayoutUiTest extends SwtBotTestBase {

  private static final String TRANSFORM_NAME = "chat";
  private static final String SHELL_TITLE = "Language model chat";
  private static final String ERROR_TITLE =
      BaseMessages.getString(LanguageModelChatMeta.class, "LanguageModelChatDialog.Error.Title");

  private final IVariables variables = new Variables();
  private final MemoryMetadataProvider metadata = new MemoryMetadataProvider();

  @BeforeAll
  static void init() throws Exception {
    registerAiProviderTypes();
    registerGuiWidgets(
        LanguageModelChatMeta.class, LanguageModelChatMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  @Test
  void noControlCoversAnotherInAnyTabForEveryProvider() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(new TransformMeta("LanguageModelChat", TRANSFORM_NAME, meta));
    AtomicReference<LanguageModelChatDialog> dialog = new AtomicReference<>();
    withDialog(
        (Shell parent) -> {
          LanguageModelChatDialog chat =
              new LanguageModelChatDialog(parent, variables, meta, pipelineMeta);
          chat.setMetadataProvider(metadata);
          dialog.set(chat);
          chat.open();
        },
        bot -> {
          bot.shell(SHELL_TITLE).activate();
          Shell shell = findShell();
          runOnUi(
              () -> {
                shell.setSize(1500, 950);
                shell.layout(true, true);
              });
          assertNoOverlaps(shell, "initial");
          assertModelTypeCombo(dialog.get());
          for (ModelType type : ModelType.values()) {
            switchProvider(dialog.get(), type);
            assertNoOverlaps(shell, "provider " + type);
          }
          // OK stores the code of the picked description, not the description itself.
          switchProvider(dialog.get(), ModelType.MISTRAL);
          bot.shell(SHELL_TITLE).activate().bot().button(buttonLabel("System.Button.OK")).click();
          assertEquals(ModelType.MISTRAL.code(), meta.getModelType());
        });
  }

  @Test
  void cancelLeavesNumericEditsAndModelTypeOutOfTheMeta() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    Double originalTemperature = meta.getOpenAiTemperature();
    String originalModelType = meta.getModelType();
    withChatDialog(
        meta,
        (bot, dialog) -> {
          setNumericText(dialog, "OPEN_AI.Temperature", "0.1");
          switchProvider(dialog, ModelType.MISTRAL);
          bot.shell(SHELL_TITLE)
              .activate()
              .bot()
              .button(buttonLabel("System.Button.Cancel"))
              .click();
          assertEquals(
              originalTemperature,
              meta.getOpenAiTemperature(),
              "Cancel keeps the numeric edit out of the meta");
          assertEquals(
              originalModelType,
              meta.getModelType(),
              "Cancel keeps the model type out of the meta");
        });
  }

  @Test
  void okRefusesAnInvalidNumber() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    Double originalTemperature = meta.getOpenAiTemperature();
    withChatDialog(
        meta,
        (bot, dialog) -> {
          setNumericText(dialog, "OPEN_AI.Temperature", "abc");
          bot.shell(SHELL_TITLE).activate().bot().button(buttonLabel("System.Button.OK")).click();
          dismissError(bot);
          assertEquals(
              originalTemperature, meta.getOpenAiTemperature(), "OK refuses the invalid value");
          bot.shell(SHELL_TITLE)
              .activate()
              .bot()
              .button(buttonLabel("System.Button.Cancel"))
              .click();
        });
  }

  @Test
  void okRefusesAnUnknownModelType() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    String originalModelType = meta.getModelType();
    withChatDialog(
        meta,
        (bot, dialog) -> {
          setModelTypeText(dialog, "bogus");
          bot.shell(SHELL_TITLE).activate().bot().button(buttonLabel("System.Button.OK")).click();
          dismissError(bot);
          assertEquals(originalModelType, meta.getModelType(), "OK refuses the unknown provider");
          bot.shell(SHELL_TITLE)
              .activate()
              .bot()
              .button(buttonLabel("System.Button.Cancel"))
              .click();
        });
  }

  @Test
  void templateDisablesTheInputFieldWidgets() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    withChatDialog(
        meta,
        (bot, dialog) -> {
          // A non-blank template replaces the input field as the prompt source.
          setPromptTemplateText(dialog, "Summarize {{field:text1}}");
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_FIELD, false);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON, false);
          assertPromptWidgetEnabled(
              dialog, LanguageModelChatMeta.WIDGET_RESOLVE_PLACEHOLDERS, false);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE, true);

          // Clearing the template enables the input field widgets again.
          setPromptTemplateText(dialog, "");
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_FIELD, true);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON, true);
          assertPromptWidgetEnabled(
              dialog, LanguageModelChatMeta.WIDGET_RESOLVE_PLACEHOLDERS, true);

          // Chat JSON input and a template conflict: a ticked box disables the empty template.
          setChatJsonSelected(dialog, true);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE, false);
          setChatJsonSelected(dialog, false);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE, true);

          bot.shell(SHELL_TITLE)
              .activate()
              .bot()
              .button(buttonLabel("System.Button.Cancel"))
              .click();
        });
  }

  @Test
  void fileFieldAndChatJsonInputExcludeEachOther() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    withChatDialog(
        meta,
        (bot, dialog) -> {
          // A file field cannot go with chat JSON input: naming one disables the box.
          setComboText(dialog, LanguageModelChatMeta.WIDGET_FILE_FIELD, "document");
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON, false);
          setComboText(dialog, LanguageModelChatMeta.WIDGET_FILE_FIELD, "");
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON, true);

          // A ticked box disables the empty file field and how its file is sent.
          setChatJsonSelected(dialog, true);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_FILE_FIELD, false);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_FILE_USAGE, false);
          setChatJsonSelected(dialog, false);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_FILE_FIELD, true);
          assertPromptWidgetEnabled(dialog, LanguageModelChatMeta.WIDGET_FILE_USAGE, true);

          bot.shell(SHELL_TITLE)
              .activate()
              .bot()
              .button(buttonLabel("System.Button.Cancel"))
              .click();
        });
  }

  @Test
  void theFileUsageComboShowsDescriptionsAndOkStoresTheCode() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setFileField("document");
    meta.setFileUsage(FileUsage.PDF);
    withChatDialog(
        meta,
        (bot, dialog) -> {
          assertEquals(
              FileUsage.PDF.getDescription(),
              comboText(dialog, LanguageModelChatMeta.WIDGET_FILE_USAGE));
          setComboText(
              dialog, LanguageModelChatMeta.WIDGET_FILE_USAGE, FileUsage.IMAGE.getDescription());
          bot.shell(SHELL_TITLE).activate().bot().button(buttonLabel("System.Button.OK")).click();
          assertEquals(FileUsage.IMAGE, meta.getFileUsage());
          assertEquals("document", meta.getFileField());
        });
  }

  private static void setComboText(LanguageModelChatDialog dialog, String widgetId, String text) {
    runOnUi(
        () -> {
          try {
            Control control = widgetsOf(dialog).getWidgetsMap().get(widgetId);
            if (control instanceof ComboVar comboVar) {
              comboVar.setText(text);
              findAll(comboVar, CCombo.class).get(0).notifyListeners(SWT.Modify, new Event());
            } else if (control instanceof Combo combo) {
              combo.setText(text);
              combo.notifyListeners(SWT.Modify, new Event());
            } else {
              throw new IllegalStateException(widgetId + " is no combo: " + control);
            }
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static String comboText(LanguageModelChatDialog dialog, String widgetId) {
    AtomicReference<String> text = new AtomicReference<>();
    runOnUi(
        () -> {
          try {
            Control control = widgetsOf(dialog).getWidgetsMap().get(widgetId);
            if (control instanceof ComboVar comboVar) {
              text.set(comboVar.getText());
            } else if (control instanceof Combo combo) {
              text.set(combo.getText());
            }
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
    return text.get();
  }

  private static void setPromptTemplateText(LanguageModelChatDialog dialog, String text) {
    runOnUi(
        () -> {
          try {
            TextVar textVar =
                (TextVar)
                    widgetsOf(dialog)
                        .getWidgetsMap()
                        .get(LanguageModelChatMeta.WIDGET_PROMPT_TEMPLATE);
            textVar.setText(text);
            findAll(textVar, Text.class).get(0).notifyListeners(SWT.Modify, new Event());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static void setChatJsonSelected(LanguageModelChatDialog dialog, boolean selected) {
    runOnUi(
        () -> {
          try {
            Button button =
                (Button)
                    widgetsOf(dialog)
                        .getWidgetsMap()
                        .get(LanguageModelChatMeta.WIDGET_INPUT_CHAT_JSON);
            button.setSelection(selected);
            button.notifyListeners(SWT.Selection, new Event());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static void assertPromptWidgetEnabled(
      LanguageModelChatDialog dialog, String widgetId, boolean enabled) {
    runOnUi(
        () -> {
          try {
            Control control = widgetsOf(dialog).getWidgetsMap().get(widgetId);
            assertEquals(enabled, firstLeafEnabled(control), widgetId + " enabled");
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  /**
   * The enabled state of the first leaf control under {@code control}. Wrapper composites such as
   * ComboVar forward setEnabled to their inner control without changing their own flag, so the
   * wrapper itself always reports enabled; the leaves are what the user interacts with.
   */
  private static boolean firstLeafEnabled(Control control) {
    while (control instanceof Composite composite && composite.getChildren().length > 0) {
      control = composite.getChildren()[0];
    }
    return control.getEnabled();
  }

  /** Open the dialog on {@code meta} and run {@code test} against it; the test closes it. */
  private void withChatDialog(
      LanguageModelChatMeta meta, BiConsumer<SWTBot, LanguageModelChatDialog> test) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(new TransformMeta("LanguageModelChat", TRANSFORM_NAME, meta));
    AtomicReference<LanguageModelChatDialog> dialog = new AtomicReference<>();
    withDialog(
        (Shell parent) -> {
          LanguageModelChatDialog chat =
              new LanguageModelChatDialog(parent, variables, meta, pipelineMeta);
          chat.setMetadataProvider(metadata);
          dialog.set(chat);
          chat.open();
        },
        bot -> {
          bot.shell(SHELL_TITLE).activate();
          test.accept(bot, dialog.get());
        });
  }

  private static void setNumericText(LanguageModelChatDialog dialog, String key, String value) {
    runOnUi(
        () -> {
          try {
            numericControl(dialog, key).setText(value);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static Text numericControl(LanguageModelChatDialog dialog, String key) throws Exception {
    for (Object field : (List<?>) field(dialog, "connectionNumerics")) {
      Method keyMethod = field.getClass().getDeclaredMethod("key");
      keyMethod.setAccessible(true);
      if (key.equals(keyMethod.invoke(field))) {
        Method controlMethod = field.getClass().getDeclaredMethod("control");
        controlMethod.setAccessible(true);
        return (Text) controlMethod.invoke(field);
      }
    }
    throw new IllegalStateException("no numeric row " + key);
  }

  private static void setModelTypeText(LanguageModelChatDialog dialog, String text) {
    runOnUi(
        () -> {
          try {
            GuiCompositeWidgets widgets = widgetsOf(dialog);
            ComboVar comboVar =
                (ComboVar) widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
            comboVar.setText(text);
            findAll(comboVar, CCombo.class).get(0).notifyListeners(SWT.Modify, new Event());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  /** Close the error box OK leaves open; fails when no error box appeared. */
  private static void dismissError(SWTBot bot) {
    bot.shell(ERROR_TITLE).activate().bot().button(buttonLabel("System.Button.OK")).click();
  }

  private Shell findShell() {
    AtomicReference<Shell> ref = new AtomicReference<>();
    runOnUi(
        () -> {
          for (Shell s : Display.getDefault().getShells()) {
            if (SHELL_TITLE.equals(s.getText())) {
              ref.set(s);
            }
          }
        });
    Shell shell = ref.get();
    assertTrue(shell != null, "dialog shell not found");
    return shell;
  }

  private static void assertModelTypeCombo(LanguageModelChatDialog dialog) {
    runOnUi(
        () -> {
          try {
            GuiCompositeWidgets widgets = widgetsOf(dialog);
            ComboVar comboVar =
                (ComboVar) widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
            CCombo inner = findAll(comboVar, CCombo.class).get(0);
            assertEquals(List.of(ModelType.modelTypeDescriptions()), List.of(inner.getItems()));
            assertEquals(
                ModelType.fromCodeOrDescription(
                        ((LanguageModelChatMeta) field(dialog, "input")).getModelType())
                    .description(),
                inner.getText());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static void switchProvider(LanguageModelChatDialog dialog, ModelType type) {
    setModelTypeText(dialog, type.description());
  }

  private static void assertNoOverlaps(Shell shell, String scenario) {
    runOnUi(
        () -> {
          Display display = shell.getDisplay();
          for (CTabFolder folder : findAll(shell, CTabFolder.class)) {
            for (CTabItem item : folder.getItems()) {
              folder.setSelection(item);
              folder.layout(true, true);
              List<Control> leaves = new ArrayList<>();
              Control content = item.getControl();
              if (content != null) {
                collectLeaves(content, leaves);
              }
              List<String> overlaps = new ArrayList<>();
              for (int i = 0; i < leaves.size(); i++) {
                for (int j = i + 1; j < leaves.size(); j++) {
                  Control a = leaves.get(i);
                  Control b = leaves.get(j);
                  if (!a.isVisible() || !b.isVisible()) {
                    continue;
                  }
                  Rectangle ra = display.map(a.getParent(), null, a.getBounds());
                  Rectangle rb = display.map(b.getParent(), null, b.getBounds());
                  Rectangle inter = ra.intersection(rb);
                  if (!inter.isEmpty() && inter.width > 2 && inter.height > 2) {
                    overlaps.add(
                        a.getClass().getSimpleName()
                            + " <-> "
                            + b.getClass().getSimpleName()
                            + " area="
                            + inter.width
                            + "x"
                            + inter.height);
                  }
                }
              }
              assertTrue(
                  overlaps.isEmpty(),
                  "tab '" + item.getText() + "' (" + scenario + "): " + overlaps);
            }
          }
        });
  }

  private static void collectLeaves(Control control, List<Control> leaves) {
    if (control instanceof Composite composite) {
      for (Control child : composite.getChildren()) {
        collectLeaves(child, leaves);
      }
    } else {
      leaves.add(control);
    }
  }

  private static GuiCompositeWidgets widgetsOf(LanguageModelChatDialog dialog) throws Exception {
    return (GuiCompositeWidgets) field(dialog, "widgets");
  }

  private static Object field(Object target, String name) throws Exception {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }
}
