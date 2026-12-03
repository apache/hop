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

package org.apache.hop.ai.metadata;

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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.apache.hop.ai.engine.AiModelCatalogTestAccess;
import org.apache.hop.ai.testing.ModelListUiSupport.StubOllama;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.ui.core.bus.HopGuiEventsHandler;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/** The model of an AI provider: chosen from the provider's list, never filled in by Hop. */
@Tag("uitest")
class AiProviderEditorUiTest extends SwtBotTestBase {

  private static final Class<?> PKG = AiProviderEditor.class;
  private static final String OLLAMA_DEFAULT = "llama3.2";

  private final MemoryMetadataProvider metadata = new MemoryMetadataProvider();

  @BeforeAll
  static void init() throws Exception {
    registerAiProviderTypes();
    registerGuiWidgets(AiProvider.class, AiProvider.GUI_WIDGETS_PARENT_ID);
  }

  @BeforeEach
  void forgetEarlierLists() {
    AiModelCatalogTestAccess.clearCache();
  }

  @Test
  void aNewProviderHasNoModelWhicheverTypeIsChosen() {
    withEditor(
        new AiProvider(),
        (editor, bot) -> {
          assertEquals("", textOf(editor.model()));
          editor.changeType("Anthropic");
          assertEquals("", textOf(editor.model()));
          editor.changeType("OpenAI");
          assertEquals("", textOf(editor.model()));
        });
  }

  @Test
  void anotherTypeClearsTheOldDefaultButKeepsAChosenModel() {
    withEditor(
        ollama("local", "http://localhost:11434", OLLAMA_DEFAULT),
        (editor, bot) -> {
          assertEquals(OLLAMA_DEFAULT, textOf(editor.model()));
          editor.changeType("OpenAI");
          assertEquals("", textOf(editor.model()), "llama3.2 means nothing to OpenAI");

          setText(editor.model(), "my-model");
          editor.changeType("Ollama");
          assertEquals("my-model", textOf(editor.model()));
        });
  }

  @Test
  void savingWithoutAModelSaysWhichDefaultIsUsedAndStillSaves() {
    withEditor(
        ollama("local", "http://localhost:11434", ""),
        (editor, bot) -> {
          AtomicBoolean saved = editor.saveInBackground();
          String title = BaseMessages.getString(PKG, "AiProviderEditor.NoModel.Title");
          SWTBot box = bot.shell(title).activate().bot();
          String message =
              onUi(
                  () ->
                      findAll(box.activeShell().widget, Label.class).stream()
                          .map(Label::getText)
                          .filter(text -> text.length() > 40)
                          .findFirst()
                          .orElse(""));
          assertTrue(message.contains("'" + OLLAMA_DEFAULT + "'"), message);
          assertFalse(message.contains("!AiProviderEditor"), message);
          box.button(buttonLabel("System.Button.OK")).click();
          waitFor(saved::get, "the save is done");
        });
    AiProvider stored = load("local");
    assertNotNull(stored, "the provider is saved");
    assertEquals("", stored.getModelName(), "no model is filled in for the user");
  }

  @Test
  void savingWithAModelAsksNothing() {
    withEditor(
        ollama("local", "http://localhost:11434", "qwen2.5"),
        (editor, bot) -> {
          AtomicBoolean saved = editor.saveInBackground();
          waitFor(saved::get, "the save is done without a question");
        });
    assertEquals("qwen2.5", load("local").getModelName());
  }

  @Test
  void theModelListComesFromTheUrlInTheEditorBeforeItIsSaved() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a", "qwen-b")) {
      withEditor(
          ollama("local", "http://localhost:1", ""),
          (editor, bot) -> {
            setText(editor.widget(AiProvider.WIDGET_BASE_URL), server.url());
            focus(editor.model());
            waitFor(() -> itemsOf(editor.model()).contains("qwen-b"), "the models are listed");
            assertEquals("", textOf(editor.model()), "listing the models chooses none");
          });
      assertNull(load("local"), "nothing was saved");
    }
  }

  // Helpers

  private AiProvider load(String name) {
    try {
      return metadata.getSerializer(AiProvider.class).load(name);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /** The editor of one provider, with what a test needs to drive it. */
  private static final class Editor {
    private final AiProviderEditor editor;

    private Editor(AiProviderEditor editor) {
      this.editor = editor;
    }

    Control model() {
      return widget(AiProvider.WIDGET_MODEL_NAME);
    }

    Control widget(String id) {
      Control control =
          onUi(() -> ((GuiCompositeWidgets) field("widgets")).getWidgetsMap().get(id));
      assertNotNull(control, "no widget " + id);
      return control;
    }

    /** Choose another provider type, as the user does in the Provider list. */
    void changeType(String typeName) {
      runOnUi(
          () -> {
            Combo type = (Combo) field("wProviderType");
            type.setText(typeName);
            if (!typeName.equals(editor.getMetadata().getPluginName())) {
              type.notifyListeners(SWT.Modify, new Event());
            }
          });
      assertEquals(typeName, onUi(() -> editor.getMetadata().getPluginName()));
    }

    /** Save as the editor's Save does; a question the editor asks keeps it waiting. */
    AtomicBoolean saveInBackground() {
      AtomicBoolean saved = new AtomicBoolean();
      Display.getDefault()
          .asyncExec(
              () -> {
                try {
                  editor.save();
                  saved.set(true);
                } catch (Exception e) {
                  throw new IllegalStateException(e);
                }
              });
      return saved;
    }

    private Object field(String name) {
      try {
        Field field = AiProviderEditor.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(editor);
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException("AiProviderEditor has no field " + name, e);
      }
    }
  }

  /**
   * Open the real editor on {@code provider} in a shell, with a Hop GUI that only knows the
   * metadata of this test, and run {@code test} on it.
   */
  @SuppressWarnings("unchecked")
  private void withEditor(AiProvider provider, BiConsumer<Editor, SWTBot> test) {
    AtomicReference<Editor> editor = new AtomicReference<>();
    // The editor tells the metadata perspective about every save; that only exists in Hop GUI.
    try (MockedStatic<MetadataPerspective> perspective = mockStatic(MetadataPerspective.class)) {
      perspective
          .when(MetadataPerspective::getInstance)
          .thenReturn(mock(MetadataPerspective.class));
      Consumer<Shell> build =
          shell -> {
            shell.setLayout(new FormLayout());
            shell.setSize(900, 600);
            IVariables variables = new Variables();
            HopGui hopGui = mock(HopGui.class);
            when(hopGui.getDisplay()).thenReturn(shell.getDisplay());
            when(hopGui.getShell()).thenReturn(shell);
            when(hopGui.getVariables()).thenReturn(variables);
            when(hopGui.getLog()).thenReturn(new LogChannel("AiProviderEditorUiTest"));
            when(hopGui.getEventsHandler()).thenReturn(mock(HopGuiEventsHandler.class));
            MetadataManager<AiProvider> manager = mock(MetadataManager.class);
            when(manager.getVariables()).thenReturn(variables);
            when(manager.getManagedClass()).thenReturn(AiProvider.class);
            try {
              IHopMetadataSerializer<AiProvider> serializer =
                  metadata.getSerializer(AiProvider.class);
              when(manager.getSerializer()).thenReturn(serializer);
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
            AiProviderEditor created = new AiProviderEditor(hopGui, manager, provider);
            created.createControl(shell);
            shell.layout(true, true);
            editor.set(new Editor(created));
          };
      withScene(build, bot -> test.accept(editor.get(), bot));
    }
  }
}
