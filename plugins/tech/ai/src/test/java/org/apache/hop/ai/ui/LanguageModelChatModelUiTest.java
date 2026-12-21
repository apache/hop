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
import static org.apache.hop.ai.testing.ModelListUiSupport.focus;
import static org.apache.hop.ai.testing.ModelListUiSupport.itemsOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.ollama;
import static org.apache.hop.ai.testing.ModelListUiSupport.onUi;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerAiProviderTypes;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerGuiWidgets;
import static org.apache.hop.ai.testing.ModelListUiSupport.runOnUi;
import static org.apache.hop.ai.testing.ModelListUiSupport.setText;
import static org.apache.hop.ai.testing.ModelListUiSupport.textOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.apache.hop.ai.engine.AiModelCatalogTestAccess;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.testing.ModelListUiSupport.StubOllama;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatDialog;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The Model field of Language Model Chat. Its list comes from this plugin, which Language Model
 * Chat finds by reflection, so the list can only be tested where both plugins are present.
 */
@Tag("uitest")
class LanguageModelChatModelUiTest extends SwtBotTestBase {

  private static final String TRANSFORM_NAME = "chat";
  private static final String SHELL_TITLE =
      BaseMessages.getString(LanguageModelChatDialog.class, "LanguageModelChatDialog.Shell.Title");

  private final IVariables variables = new Variables();
  private final MemoryMetadataProvider metadata = new MemoryMetadataProvider();
  private MultiMetadataProvider hopGuiMetadata;

  @BeforeAll
  static void init() throws Exception {
    registerAiProviderTypes();
    registerGuiWidgets(
        LanguageModelChatMeta.class, LanguageModelChatMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  /** The AI provider field lists the providers of the metadata Hop GUI has open. */
  @BeforeEach
  void openMetadata() {
    AiModelCatalogTestAccess.clearCache();
    hopGuiMetadata = HopGui.getInstance().getMetadataProvider();
    HopGui.getInstance().setMetadataProvider(new MultiMetadataProvider(variables, metadata));
  }

  @AfterEach
  void restoreMetadata() {
    HopGui.getInstance().setMetadataProvider(hopGuiMetadata);
  }

  @Test
  void theModelListShowsTheModelsOfTheSelectedProvider() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a", "qwen-b")) {
      metadata.getSerializer(AiProvider.class).save(ollama("local", server.url(), ""));
      LanguageModelChatMeta meta = chatMeta("local", "");
      withChatDialog(
          meta,
          (dialog, model) -> {
            assertEquals("", textOf(model));
            assertEquals(0, server.requests(), "opening the dialog asks the provider nothing");
            focus(model);
            waitFor(() -> itemsOf(model).contains("qwen-b"), "the models are listed");
            assertEquals(List.of("qwen-a", "qwen-b"), itemsOf(model));
            dialog.button(buttonLabel("System.Button.Cancel")).click();
          });
    }
  }

  @Test
  void aChosenModelAndAVariableAreKept() throws Exception {
    metadata.getSerializer(AiProvider.class).save(ollama("local", "http://localhost:1", ""));
    LanguageModelChatMeta meta = chatMeta("local", "qwen-a");
    withChatDialog(
        meta,
        (dialog, model) -> {
          assertEquals("qwen-a", textOf(model));
          setText(model, "${CHAT_MODEL}");
          dialog.button(buttonLabel("System.Button.OK")).click();
        });
    assertEquals("${CHAT_MODEL}", meta.getModelName());
    assertEquals("local", meta.getAiProviderName());
  }

  @Test
  void aTransformFromBeforeOpensWithoutAModelAndKeepsItsOwnSettings() {
    // Saved before the Model field existed: no provider, the model in the OpenAI settings.
    LanguageModelChatMeta meta = chatMeta("", "");
    meta.setOpenAiModelName("gpt-4o-mini");
    withChatDialog(
        meta,
        (dialog, model) -> {
          assertEquals("", textOf(model));
          dialog.button(buttonLabel("System.Button.OK")).click();
        });
    assertTrue(Utils.isEmpty(meta.getModelName()), "no model was filled in");
    assertEquals("gpt-4o-mini", meta.getOpenAiModelName());
  }

  @Test
  void theSettingsBelowTheModelDoNotCoverIt() {
    LanguageModelChatMeta meta = chatMeta("", "");
    withChatDialog(
        meta,
        (dialog, model) -> {
          List<String> covering =
              onUi(
                  () -> {
                    Rectangle field = boundsOnDisplay(model);
                    return findAll(model.getShell(), Control.class).stream()
                        .filter(control -> !(control instanceof Composite))
                        .filter(Control::isVisible)
                        .filter(control -> !isInside(control, model))
                        .filter(control -> boundsOnDisplay(control).intersects(field))
                        .map(control -> control.getClass().getSimpleName() + " " + control)
                        .toList();
                  });
          assertEquals(List.of(), covering, "controls on top of the Model field");
          dialog.button(buttonLabel("System.Button.Cancel")).click();
        });
  }

  @Test
  void switchingTheModelApiDoesNotStackModelListRequests() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a")) {
      metadata.getSerializer(AiProvider.class).save(ollama("local", server.url(), ""));
      LanguageModelChatMeta meta = chatMeta("local", "");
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
            SWTBot shell = bot.shell(SHELL_TITLE).activate().bot();
            Control model = onUi(() -> modelField(dialog.get()));
            assertNotNull(model, "the dialog has a Model field");
            assertEquals(0, server.requests(), "opening the dialog asks the provider nothing");
            for (int i = 0; i < 4; i++) {
              switchModelType(dialog.get(), i % 2 == 0 ? ModelType.MISTRAL : ModelType.OPEN_AI);
            }
            assertEquals(0, server.requests(), "switching the Model API asks the provider nothing");
            focus(model);
            waitFor(() -> itemsOf(model).contains("qwen-a"), "the models are listed");
            assertEquals(1, server.requests(), "one focus causes one request, not one per switch");
            shell.button(buttonLabel("System.Button.Cancel")).click();
          });
    }
  }

  // Helpers

  private static LanguageModelChatMeta chatMeta(String provider, String model) {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setAiProviderName(provider);
    meta.setModelName(model);
    return meta;
  }

  /** Open the dialog and run {@code test} on it with the Model field; the test closes it. */
  private void withChatDialog(LanguageModelChatMeta meta, BiConsumer<SWTBot, Control> test) {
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
          SWTBot shell = bot.shell(SHELL_TITLE).activate().bot();
          Control model = onUi(() -> modelField(dialog.get()));
          assertNotNull(model, "the dialog has a Model field");
          test.accept(shell, model);
        });
  }

  private static void switchModelType(LanguageModelChatDialog dialog, ModelType type) {
    runOnUi(
        () -> {
          try {
            Field field = LanguageModelChatDialog.class.getDeclaredField("widgets");
            field.setAccessible(true);
            GuiCompositeWidgets widgets = (GuiCompositeWidgets) field.get(dialog);
            ComboVar comboVar =
                (ComboVar) widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
            comboVar.setText(type.description());
            findAll(comboVar, CCombo.class).get(0).notifyListeners(SWT.Modify, new Event());
          } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static Control modelField(LanguageModelChatDialog dialog) {
    try {
      Field field = LanguageModelChatDialog.class.getDeclaredField("widgets");
      field.setAccessible(true);
      GuiCompositeWidgets widgets = (GuiCompositeWidgets) field.get(dialog);
      return widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_NAME);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Rectangle boundsOnDisplay(Control control) {
    Rectangle bounds = control.getBounds();
    return Display.getDefault().map(control.getParent(), null, bounds);
  }

  private static boolean isInside(Control control, Control container) {
    for (Control current = control; current != null; current = current.getParent()) {
      if (current == container) {
        return true;
      }
    }
    return false;
  }
}
