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

package org.apache.hop.ai.transforms.structuredextract;

import static org.apache.hop.ai.testing.ModelListUiSupport.focus;
import static org.apache.hop.ai.testing.ModelListUiSupport.itemsOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.ollama;
import static org.apache.hop.ai.testing.ModelListUiSupport.onUi;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerAiProviderTypes;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerGuiWidgets;
import static org.apache.hop.ai.testing.ModelListUiSupport.setText;
import static org.apache.hop.ai.testing.ModelListUiSupport.textOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import org.apache.hop.ai.engine.AiModelCatalogTestAccess;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.testing.ModelListUiSupport.StubOllama;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The model of Structured Extract is chosen from the provider's list. Extract Graph builds its
 * Model field the same way.
 */
@Tag("uitest")
class StructuredExtractModelUiTest extends SwtBotTestBase {

  private static final String SHELL_TITLE =
      BaseMessages.getString(StructuredExtractMeta.class, "StructuredExtractDialog.Shell.Title");

  private final IVariables variables = new Variables();
  private final MemoryMetadataProvider metadata = new MemoryMetadataProvider();
  private MultiMetadataProvider hopGuiMetadata;

  @BeforeAll
  static void init() throws Exception {
    registerAiProviderTypes();
    registerGuiWidgets(
        StructuredExtractMeta.class, StructuredExtractMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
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
  void theSavedModelStaysWhenTheListIsLoaded() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a", "qwen-b")) {
      metadata.getSerializer(AiProvider.class).save(ollama("local", server.url(), ""));
      StructuredExtractMeta meta = extractMeta("local", "my-own-model");
      withExtractDialog(
          meta,
          (dialog, model) -> {
            assertInstanceOf(ComboVar.class, model, "a list that also takes a variable");
            assertEquals("my-own-model", textOf(model));
            focus(model);
            waitFor(() -> itemsOf(model).contains("qwen-b"), "the models are listed");
            assertTrue(itemsOf(model).contains("qwen-a"));
            assertEquals("my-own-model", textOf(model));
            dialog.button(buttonLabel("System.Button.OK")).click();
          });
      assertEquals("my-own-model", meta.getModelName());
    }
  }

  @Test
  void aModelFromTheListIsStored() throws Exception {
    metadata.getSerializer(AiProvider.class).save(ollama("local", "http://localhost:1", ""));
    StructuredExtractMeta meta = extractMeta("local", "");
    withExtractDialog(
        meta,
        (dialog, model) -> {
          assertEquals("", textOf(model));
          setText(model, "qwen-b");
          dialog.button(buttonLabel("System.Button.OK")).click();
        });
    assertEquals("qwen-b", meta.getModelName());
  }

  // Helpers

  private static StructuredExtractMeta extractMeta(String provider, String model) {
    StructuredExtractMeta meta = new StructuredExtractMeta();
    meta.setDefault();
    meta.setAiProvider(provider);
    meta.setModelName(model);
    return meta;
  }

  /** Open the dialog and run {@code test} on it with the Model field; the test closes it. */
  private void withExtractDialog(StructuredExtractMeta meta, BiConsumer<SWTBot, Control> test) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(new TransformMeta("StructuredExtract", "extract", meta));
    AtomicReference<StructuredExtractDialog> dialog = new AtomicReference<>();
    withDialog(
        (Shell parent) -> {
          StructuredExtractDialog extract =
              new StructuredExtractDialog(parent, variables, meta, pipelineMeta);
          extract.setMetadataProvider(metadata);
          dialog.set(extract);
          extract.open();
        },
        bot -> {
          SWTBot shell = bot.shell(SHELL_TITLE).activate().bot();
          Control model = onUi(() -> modelField(dialog.get()));
          test.accept(shell, model);
        });
  }

  private static Control modelField(StructuredExtractDialog dialog) {
    try {
      Field field = StructuredExtractDialog.class.getDeclaredField("widgets");
      field.setAccessible(true);
      GuiCompositeWidgets widgets = (GuiCompositeWidgets) field.get(dialog);
      return widgets.getWidgetsMap().get(StructuredExtractMeta.WIDGET_MODEL_NAME);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
