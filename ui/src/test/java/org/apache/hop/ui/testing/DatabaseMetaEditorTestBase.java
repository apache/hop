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

package org.apache.hop.ui.testing;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.function.Consumer;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.ui.core.database.DatabaseMetaEditor;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.mockito.MockedStatic;

/**
 * Opens the real {@link DatabaseMetaEditor} on a database plugin, so a test sees what a user sees:
 * the editor finds the plugin's widgets listener, forwards the composite callbacks to it, and makes
 * a new one when the connection type is changed. Testing the listener on a bare composite skips all
 * of that.
 */
public abstract class DatabaseMetaEditorTestBase extends SwtBotTestBase {

  /** The editor of one connection, with what a test needs to drive it. */
  protected static final class Editor {
    private final DatabaseMetaEditor editor;

    private Editor(DatabaseMetaEditor editor) {
      this.editor = editor;
    }

    /** The database specific widgets; the editor builds a new set on every type change. */
    public GuiCompositeWidgets widgets() {
      return (GuiCompositeWidgets) field("guiCompositeWidgets");
    }

    public void changeConnectionType(String typeDescription) {
      ((Combo) field("wConnectionType")).setText(typeDescription);
    }

    public void check(String widgetId, boolean selected) {
      Button button = (Button) widget(widgetId);
      button.setSelection(selected);
      button.notifyListeners(SWT.Selection, new Event());
    }

    public void select(String widgetId, String text) {
      Combo combo = (Combo) widget(widgetId);
      combo.setText(text);
      combo.notifyListeners(SWT.Selection, new Event());
    }

    public Control widget(String widgetId) {
      Control control = widgets().getWidgetsMap().get(widgetId);
      assertNotNull(control, "no widget registered for " + widgetId);
      return control;
    }

    private Object field(String name) {
      try {
        Field field = DatabaseMetaEditor.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(editor);
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException("DatabaseMetaEditor has no field " + name, e);
      }
    }
  }

  /**
   * Opens the editor on a connection of the given database, filled in with its values, and runs the
   * test on it.
   */
  @SuppressWarnings("unchecked")
  protected void withEditor(IDatabase database, Consumer<Editor> test) {
    ensureDisplay();
    registerGuiPluginElements(database);

    DatabaseMetaPlugin plugin = database.getClass().getAnnotation(DatabaseMetaPlugin.class);
    database.setPluginId(plugin.type());
    database.setPluginName(plugin.typeDescription());
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setName("test");
    databaseMeta.setIDatabase(database);

    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    // The editor reports every change to the metadata perspective, which only exists in a running
    // Hop GUI.
    //
    try (MockedStatic<MetadataPerspective> perspective = mockStatic(MetadataPerspective.class)) {
      perspective
          .when(MetadataPerspective::getInstance)
          .thenReturn(mock(MetadataPerspective.class));

      IVariables variables = new Variables();
      HopGui hopGui = mock(HopGui.class);
      when(hopGui.getDisplay()).thenReturn(display);
      when(hopGui.getShell()).thenReturn(shell);
      when(hopGui.getVariables()).thenReturn(variables);
      when(hopGui.getLog()).thenReturn(new LogChannel("DatabaseMetaEditorTest"));
      MetadataManager<DatabaseMeta> manager = mock(MetadataManager.class);
      when(manager.getVariables()).thenReturn(variables);
      when(manager.getManagedClass()).thenReturn(DatabaseMeta.class);

      DatabaseMetaEditor editor = new DatabaseMetaEditor(hopGui, manager, databaseMeta);
      editor.createControl(shell);
      editor.setWidgetsContent();

      test.accept(new Editor(editor));
    } finally {
      if (!shell.isDisposed()) {
        shell.dispose();
      }
    }
  }

  /**
   * The registry appends without checking for duplicates, so it is only initialised when no other
   * test class in this JVM has done it yet.
   */
  private static void registerGuiPluginElements(IDatabase database) {
    if (GuiRegistry.getInstance()
            .findGuiElements(
                database.getClass().getName(), DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID)
        == null) {
      try {
        HopGuiEnvironment.init();
      } catch (Exception e) {
        throw new IllegalStateException("Unable to register the GUI plugins", e);
      }
    }
  }

  protected static void assertVisible(Editor editor, String widgetId) {
    assertTrue(editor.widget(widgetId).getVisible(), widgetId + " should be visible");
  }

  protected static void assertHidden(Editor editor, String widgetId) {
    assertFalse(editor.widget(widgetId).getVisible(), widgetId + " should be hidden");
  }

  protected static void assertEnabled(Editor editor, String widgetId) {
    assertTrue(isEnabled(editor.widget(widgetId)), widgetId + " should be enabled");
  }

  protected static void assertDisabled(Editor editor, String widgetId) {
    assertFalse(isEnabled(editor.widget(widgetId)), widgetId + " should be disabled");
  }

  /** A {@link TextVar} passes setEnabled on to its text field and keeps itself enabled. */
  private static boolean isEnabled(Control control) {
    return control instanceof TextVar textVar
        ? textVar.getTextWidget().getEnabled()
        : control.getEnabled();
  }
}
