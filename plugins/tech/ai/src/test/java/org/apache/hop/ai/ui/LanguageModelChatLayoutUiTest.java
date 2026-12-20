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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatDialog;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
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
    runOnUi(
        () -> {
          try {
            GuiCompositeWidgets widgets = widgetsOf(dialog);
            ComboVar comboVar =
                (ComboVar) widgets.getWidgetsMap().get(LanguageModelChatMeta.WIDGET_MODEL_TYPE);
            comboVar.setText(type.description());
            findAll(comboVar, CCombo.class).get(0).notifyListeners(SWT.Modify, new Event());
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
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
