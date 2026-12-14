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

package org.apache.hop.ui.hopgui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.KeyboardShortcut;
import org.apache.hop.ui.core.widget.MetaSelectionLine;
import org.apache.hop.ui.core.widget.StyledTextComp;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.apache.hop.ui.hopgui.file.workflow.HopGuiWorkflowGraph;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.custom.StyledText;
import org.eclipse.swt.events.KeyEvent;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.widgets.Canvas;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Spinner;
import org.eclipse.swt.widgets.Table;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swt.widgets.Tree;
import org.junit.jupiter.api.Test;

/**
 * Tests keyboard shortcut dispatching, in particular for shortcuts that a {@code @GuiPlugin} class
 * inherits from a super class. The canvas navigation keys (arrows, HOME, zoom) of the pipeline and
 * workflow graphs are declared on {@code DragViewZoomBase} and inherited, so they only work when
 * inherited shortcuts are dispatched.
 */
class HopGuiKeyHandlerTest {

  /** Stands in for DragViewZoomBase: declares the canvas navigation shortcut. */
  public static class NavigationBase {
    public int left;
    public int leftFast;

    @GuiKeyboardShortcut(key = SWT.ARROW_LEFT)
    @GuiOsxKeyboardShortcut(key = SWT.ARROW_LEFT)
    public void viewLeft() {
      left++;
    }

    @GuiKeyboardShortcut(shift = true, key = SWT.ARROW_LEFT)
    @GuiOsxKeyboardShortcut(shift = true, key = SWT.ARROW_LEFT)
    public void viewLeftFast() {
      leftFast++;
    }
  }

  /** Stands in for HopGuiPipelineGraph: the @GuiPlugin class that inherits the shortcuts. */
  public static class NavigationGraph extends NavigationBase {}

  @Test
  void shortcutInheritedFromSuperClassIsDispatched() {
    NavigationGraph graph = new NavigationGraph();
    registerShortcutsLikeHopGuiEnvironment(NavigationGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      keyHandler.keyPressed(canvasKey(SWT.ARROW_LEFT, SWT.NONE));
      assertEquals(1, graph.left, "Bare arrow key must reach the inherited canvas pan method");

      keyHandler.keyPressed(canvasKey(SWT.ARROW_LEFT, SWT.SHIFT));
      assertEquals(1, graph.leftFast, "Shift+arrow must reach the inherited large step method");
      assertEquals(1, graph.left, "Shift+arrow must not also trigger the small step");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  /** Canvas keys that also edit the digits in a spinner. */
  public static class SpinnerCanvasKeys {
    public int shifted;
    public int deleted;
    public int homed;
    public int ended;

    @GuiKeyboardShortcut(shift = true, key = SWT.ARROW_LEFT)
    @GuiOsxKeyboardShortcut(shift = true, key = SWT.ARROW_LEFT)
    public void viewLeftFast() {
      shifted++;
    }

    @GuiKeyboardShortcut(shift = true, key = SWT.ARROW_RIGHT)
    @GuiOsxKeyboardShortcut(shift = true, key = SWT.ARROW_RIGHT)
    public void viewRightFast() {
      shifted++;
    }

    @GuiKeyboardShortcut(key = SWT.DEL)
    @GuiOsxKeyboardShortcut(key = SWT.DEL)
    public void deleteSelected() {
      deleted++;
    }

    @GuiKeyboardShortcut(key = SWT.HOME)
    @GuiOsxKeyboardShortcut(key = SWT.HOME)
    public void viewReset() {
      homed++;
    }

    @GuiKeyboardShortcut(key = SWT.END)
    @GuiOsxKeyboardShortcut(key = SWT.END)
    public void viewEnd() {
      ended++;
    }
  }

  @Test
  void editingKeysStayInASpinner() {
    SpinnerCanvasKeys graph = new SpinnerCanvasKeys();
    registerShortcutsLikeHopGuiEnvironment(SpinnerCanvasKeys.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      Spinner spinner = mock(Spinner.class);
      keyHandler.keyPressed(keyEvent(spinner, SWT.ARROW_LEFT, SWT.SHIFT));
      keyHandler.keyPressed(keyEvent(spinner, SWT.ARROW_RIGHT, SWT.SHIFT));
      keyHandler.keyPressed(keyEvent(spinner, SWT.HOME, SWT.NONE));
      keyHandler.keyPressed(keyEvent(spinner, SWT.END, SWT.NONE));
      keyHandler.keyPressed(keyEvent(spinner, SWT.DEL, SWT.NONE));
      assertEquals(0, graph.shifted, "Shift+arrow must extend the selection in the number");
      assertEquals(0, graph.homed, "Home must move the caret in the number");
      assertEquals(0, graph.ended, "End must move the caret in the number");
      assertEquals(0, graph.deleted, "Delete must remove a digit, not the selected transforms");

      keyHandler.keyPressed(canvasKey(SWT.ARROW_LEFT, SWT.SHIFT));
      keyHandler.keyPressed(canvasKey(SWT.DEL, SWT.NONE));
      assertEquals(1, graph.shifted, "Shift+arrow on the canvas still moves the selection");
      assertEquals(1, graph.deleted, "Delete on the canvas still deletes the selection");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  @Test
  void arrowKeysAreLeftToTextWidgets() {
    NavigationGraph graph = new NavigationGraph();
    registerShortcutsLikeHopGuiEnvironment(NavigationGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      KeyEvent event = keyEvent(mock(Text.class), SWT.ARROW_LEFT, SWT.NONE);
      keyHandler.keyPressed(event);
      assertEquals(0, graph.left, "Arrow keys must stay in text widgets for caret movement");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  /**
   * Pipeline graphs bind Space to "show output fields". That must not eat Space in a filter Text
   * (the palette tree search box).
   */
  public static class SpaceGraph {
    public int spaces;
    public int letters;

    @GuiKeyboardShortcut(key = ' ')
    @GuiOsxKeyboardShortcut(key = ' ')
    public void showOutputFields() {
      spaces++;
    }

    @GuiKeyboardShortcut(key = 'z')
    @GuiOsxKeyboardShortcut(key = 'z')
    public void openReferencedObject() {
      letters++;
    }
  }

  @Test
  void spaceAndLettersAreLeftToTextWidgets() {
    SpaceGraph graph = new SpaceGraph();
    registerShortcutsLikeHopGuiEnvironment(SpaceGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      KeyEvent spaceInText = keyEvent(mock(Text.class), SWT.SPACE, SWT.NONE);
      spaceInText.character = ' ';
      keyHandler.keyPressed(spaceInText);
      assertEquals(0, graph.spaces, "Space must type into text widgets, not run graph shortcuts");
      assertTrue(spaceInText.doit, "Space must not be consumed when a text widget has focus");

      KeyEvent letterInText = keyEvent(mock(Text.class), 'z', SWT.NONE);
      letterInText.character = 'z';
      keyHandler.keyPressed(letterInText);
      assertEquals(
          0, graph.letters, "Letters must type into text widgets, not run graph shortcuts");

      KeyEvent spaceOnCanvas = canvasKey(SWT.SPACE, SWT.NONE);
      spaceOnCanvas.character = ' ';
      keyHandler.keyPressed(spaceOnCanvas);
      assertEquals(1, graph.spaces, "Space on the canvas still runs the graph shortcut");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  /** Stands in for the perspectives opened with Ctrl/Cmd+Shift+A and Ctrl/Cmd+Shift+C. */
  public static class PerspectiveShortcuts {
    public int assistant;
    public int selectAll;
    public int shiftedPaste;

    @GuiKeyboardShortcut(control = true, shift = true, key = 'a', global = true)
    @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'a', global = true)
    public void activateAssistant() {
      assistant++;
    }

    @GuiKeyboardShortcut(control = true, key = 'a')
    @GuiOsxKeyboardShortcut(command = true, key = 'a')
    public void selectAllInGraph() {
      selectAll++;
    }

    @GuiKeyboardShortcut(control = true, shift = true, key = 'v', global = true)
    @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'v', global = true)
    public void shiftedPaste() {
      shiftedPaste++;
    }
  }

  @Test
  void shiftedClipboardChordsRunShortcutsFromTextWidgets() {
    PerspectiveShortcuts shortcuts = new PerspectiveShortcuts();
    registerShortcutsLikeHopGuiEnvironment(PerspectiveShortcuts.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(shortcuts);
    try {
      keyHandler.keyPressed(keyEvent(mock(Text.class), 'a', SWT.CONTROL | SWT.SHIFT));
      assertEquals(
          1, shortcuts.assistant, "Ctrl+Shift+A must open the AI Assistant from a text field");

      keyHandler.keyPressed(keyEvent(mock(Text.class), 'a', SWT.CONTROL));
      assertEquals(0, shortcuts.selectAll, "Ctrl+A in a text field still selects the text");

      keyHandler.keyPressed(keyEvent(mock(Text.class), 'v', SWT.CONTROL | SWT.SHIFT));
      assertEquals(0, shortcuts.shiftedPaste, "Ctrl+Shift+V in a text field stays with the field");
    } finally {
      keyHandler.removeParentObjectToHandle(shortcuts);
    }
  }

  /** Stands in for HopGui align / distribute shortcuts, which share chords with word movement. */
  public static class AlignGraph {
    public int alignLeft;
    public int distributeRight;
    public int previousFile;
    public int copies;

    @GuiKeyboardShortcut(control = true, key = SWT.ARROW_LEFT)
    @GuiOsxKeyboardShortcut(command = true, key = SWT.ARROW_LEFT)
    public void alignLeft() {
      alignLeft++;
    }

    @GuiKeyboardShortcut(alt = true, key = SWT.ARROW_RIGHT)
    @GuiOsxKeyboardShortcut(alt = true, key = SWT.ARROW_RIGHT)
    public void distributeRight() {
      distributeRight++;
    }

    @GuiKeyboardShortcut(control = true, alt = true, key = SWT.ARROW_LEFT)
    @GuiOsxKeyboardShortcut(command = true, alt = true, key = SWT.ARROW_LEFT)
    public void previousFile() {
      previousFile++;
    }

    @GuiKeyboardShortcut(control = true, key = 'c')
    @GuiOsxKeyboardShortcut(command = true, key = 'c')
    public void copySelected() {
      copies++;
    }
  }

  @Test
  void horizontalWordKeysStayInTextWidgets() {
    AlignGraph graph = new AlignGraph();
    registerShortcutsLikeHopGuiEnvironment(AlignGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      KeyEvent inText = keyEvent(mock(Text.class), SWT.ARROW_LEFT, SWT.CONTROL);
      keyHandler.keyPressed(inText);
      assertEquals(0, graph.alignLeft, "Ctrl+Left in a text field must not align");
      assertTrue(inText.doit, "Ctrl+Left must stay with the text widget");

      KeyEvent shiftInText = keyEvent(mock(Text.class), SWT.ARROW_RIGHT, SWT.CONTROL | SWT.SHIFT);
      keyHandler.keyPressed(shiftInText);
      assertTrue(shiftInText.doit, "Shift+Ctrl+Right selects by word and must not be consumed");

      KeyEvent commandInText = keyEvent(mock(Text.class), SWT.ARROW_LEFT, SWT.COMMAND);
      keyHandler.keyPressed(commandInText);
      assertEquals(0, graph.alignLeft);
      assertTrue(commandInText.doit, "Command+Left stays in the text field (line edge on macOS)");

      KeyEvent altInText = keyEvent(mock(Text.class), SWT.ARROW_RIGHT, SWT.ALT);
      keyHandler.keyPressed(altInText);
      assertEquals(0, graph.distributeRight, "Alt+Right in a text field must not distribute");
      assertTrue(altInText.doit);

      KeyEvent onCanvas = canvasKey(SWT.ARROW_LEFT, SWT.CONTROL);
      keyHandler.keyPressed(onCanvas);
      assertEquals(1, graph.alignLeft, "Ctrl+Left on the canvas still aligns");
      assertFalse(onCanvas.doit);

      KeyEvent fileNav = keyEvent(mock(Text.class), SWT.ARROW_LEFT, SWT.CONTROL | SWT.ALT);
      keyHandler.keyPressed(fileNav);
      assertEquals(1, graph.previousFile, "Ctrl+Alt+Left is file navigation, not word movement");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  @Test
  void emptySelectionCopyDoesNotCopyTheGraph() {
    AlignGraph graph = new AlignGraph();
    registerShortcutsLikeHopGuiEnvironment(AlignGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      Text text = mock(Text.class);
      when(text.getSelectionCount()).thenReturn(3);
      KeyEvent selected = keyEvent(text, 'c', SWT.CONTROL);
      keyHandler.keyPressed(selected);
      assertEquals(0, graph.copies, "Ctrl+C in a text field must not copy the graph");
      assertTrue(selected.doit, "A selection is copied by the widget itself");
      verify(text, never()).copy();

      Text empty = mock(Text.class);
      when(empty.getText()).thenReturn("ab\ncd");
      when(empty.getCaretPosition()).thenReturn(0);
      when(empty.getEditable()).thenReturn(true);
      KeyEvent line = keyEvent(empty, 'c', SWT.CONTROL);
      keyHandler.keyPressed(line);
      assertEquals(0, graph.copies);
      assertFalse(line.doit, "Copying the current line consumes the key");
      verify(empty).setSelection(0, 3);
      verify(empty).copy();
      verify(empty).setSelection(0);
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  /** Stands in for the Edit / Select All shortcut on the graph and the main menu. */
  public static class SelectAllGraph {
    public int selected;

    @GuiKeyboardShortcut(control = true, key = 'a')
    @GuiOsxKeyboardShortcut(command = true, key = 'a')
    public void selectAll() {
      selected++;
    }
  }

  @Test
  void selectAllStaysInTextWidgets() {
    SelectAllGraph graph = new SelectAllGraph();
    registerShortcutsLikeHopGuiEnvironment(SelectAllGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      Text text = mock(Text.class);
      KeyEvent ctrl = keyEvent(text, 'a', SWT.CONTROL);
      keyHandler.keyPressed(ctrl);
      assertEquals(0, graph.selected, "Ctrl+A in a text field must not select the graph");
      assertFalse(ctrl.doit, "Selecting the text consumes the key");
      verify(text).selectAll();

      KeyEvent command = keyEvent(text, 'A', SWT.COMMAND);
      keyHandler.keyPressed(command);
      assertEquals(0, graph.selected, "Command+A selects the field on macOS");
      assertFalse(command.doit);
      verify(text, times(2)).selectAll();

      Combo combo = mock(Combo.class);
      when(combo.getText()).thenReturn("field");
      KeyEvent comboKey = keyEvent(combo, 'a', SWT.CONTROL);
      keyHandler.keyPressed(comboKey);
      assertEquals(0, graph.selected);
      assertFalse(comboKey.doit);
      verify(combo).setSelection(new Point(0, 5));

      CCombo ccombo = mock(CCombo.class);
      when(ccombo.getText()).thenReturn("ab");
      KeyEvent ccomboKey = keyEvent(ccombo, 'a', SWT.CONTROL);
      keyHandler.keyPressed(ccomboKey);
      assertFalse(ccomboKey.doit);
      verify(ccombo).setSelection(new Point(0, 2));

      StyledText styled = mock(StyledText.class);
      KeyEvent styledKey = keyEvent(styled, 'a', SWT.CONTROL);
      keyHandler.keyPressed(styledKey);
      assertFalse(styledKey.doit, "StyledText has no Ctrl+A binding of its own");
      verify(styled).selectAll();

      KeyEvent shifted = keyEvent(text, 'a', SWT.CONTROL | SWT.SHIFT);
      keyHandler.keyPressed(shifted);
      assertEquals(0, graph.selected, "Ctrl+Shift+A must not select the graph");
      assertTrue(shifted.doit, "Ctrl+Shift+A is not select-all");
      verify(text, times(2)).selectAll();

      KeyEvent onCanvas = canvasKey('a', SWT.CONTROL);
      keyHandler.keyPressed(onCanvas);
      assertEquals(1, graph.selected, "Ctrl+A on the canvas still selects the graph");
      assertFalse(onCanvas.doit);
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  /** Stands in for the Edit / Undo shortcut on the graph and the main menu. */
  public static class HistoryGraph {
    public int undos;
    public int redos;

    @GuiKeyboardShortcut(control = true, key = 'z')
    @GuiOsxKeyboardShortcut(command = true, key = 'z')
    public void undo() {
      undos++;
    }

    @GuiKeyboardShortcut(control = true, shift = true, key = 'z')
    @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'z')
    public void redo() {
      redos++;
    }
  }

  @Test
  void undoRedoStayInEditorsThatKeepTheirOwnHistory() {
    HistoryGraph graph = new HistoryGraph();
    registerShortcutsLikeHopGuiEnvironment(HistoryGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      StyledText editor = mock(StyledText.class);
      when(editor.getData(HopGuiKeyHandler.HOP_TEXT_EDITOR_HISTORY)).thenReturn(Boolean.TRUE);

      KeyEvent undo = keyEvent(editor, 'z', SWT.CONTROL);
      keyHandler.keyPressed(undo);
      assertEquals(0, graph.undos, "Ctrl+Z in a script editor must not undo the graph");
      assertTrue(undo.doit, "The editor performs undo; this handler must not consume the key");

      KeyEvent command = keyEvent(editor, 'z', SWT.COMMAND);
      keyHandler.keyPressed(command);
      assertEquals(0, graph.undos, "Cmd+Z in a script editor must not undo the graph either");

      KeyEvent upper = keyEvent(editor, 'Z', SWT.CONTROL);
      keyHandler.keyPressed(upper);
      assertEquals(0, graph.undos, "Ctrl+Z must match regardless of key-code case");

      KeyEvent redo = keyEvent(editor, 'y', SWT.CONTROL);
      keyHandler.keyPressed(redo);
      assertEquals(0, graph.redos);
      assertTrue(redo.doit, "Ctrl+Y stays with the editor");

      KeyEvent shiftRedo = keyEvent(editor, 'z', SWT.CONTROL | SWT.SHIFT);
      keyHandler.keyPressed(shiftRedo);
      assertEquals(0, graph.redos, "Ctrl+Shift+Z in a script editor must not redo the graph");
      assertTrue(shiftRedo.doit);

      KeyEvent outside = keyEvent(mock(StyledText.class), 'z', SWT.CONTROL);
      keyHandler.keyPressed(outside);
      assertEquals(1, graph.undos, "Ctrl+Z outside that editor still undoes the graph");
      assertFalse(outside.doit);
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  @Test
  void arrowKeysAreLeftToTablesAndTrees() {
    NavigationGraph graph = new NavigationGraph();
    registerShortcutsLikeHopGuiEnvironment(NavigationGraph.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(graph);
    try {
      // Tables and trees live inside the graph as well: log, preview and result tabs
      keyHandler.keyPressed(keyEvent(mock(Table.class), SWT.ARROW_LEFT, SWT.NONE));
      keyHandler.keyPressed(keyEvent(mock(Tree.class), SWT.ARROW_LEFT, SWT.NONE));
      keyHandler.keyPressed(keyEvent(mock(Table.class), SWT.ARROW_LEFT, SWT.SHIFT));
      assertEquals(0, graph.left, "Arrow keys must stay in tables and trees to move through rows");
      assertEquals(0, graph.leftFast, "Shift+arrow must stay in tables to extend the selection");
    } finally {
      keyHandler.removeParentObjectToHandle(graph);
    }
  }

  @Test
  void attachesToWidgetsCreatedAfterTheShellWasHandled() {
    // A metadata editor that rebuilds a section (e.g. the OAuth 2 fields of a REST connection)
    // creates widgets that never got the key listener, so Ctrl+S did nothing while they had focus.
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    Shell shell = mock(Shell.class);
    Text lateCreatedWidget = mock(Text.class);
    when(lateCreatedWidget.getShell()).thenReturn(shell);

    assertFalse(
        keyHandler.attachTo(lateCreatedWidget),
        "Widgets of a shell we don't handle must be left alone");

    keyHandler.addHandledShell(null, shell);

    assertTrue(keyHandler.attachTo(lateCreatedWidget));
    verify(lateCreatedWidget).addKeyListener(keyHandler);
  }

  @Test
  void doesNotAttachToWidgetsThatPassKeyListenersOn() {
    // TextVar styles itself before creating the Text inside it and passes key listeners on to that
    // Text, so attaching while it is being built threw a NullPointerException. The Text inside it
    // is styled separately, which is where it gets the handler.
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    Shell shell = mock(Shell.class);
    TextVar textVar = mock(TextVar.class);
    when(textVar.getShell()).thenReturn(shell);
    keyHandler.addHandledShell(null, shell);

    assertFalse(keyHandler.attachTo(textVar));
    verify(textVar, never()).addKeyListener(keyHandler);
  }

  @Test
  void doesNotAttachToWidgetsThatOnlyPassOnTheirListeners() {
    // MetaSelectionLine and StyledTextComp delegate addListener() instead of addKeyListener(), so
    // they were not recognised and opening a metadata editor threw a NullPointerException.
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    Shell shell = mock(Shell.class);
    MetaSelectionLine<?> metaSelectionLine = mock(MetaSelectionLine.class);
    when(metaSelectionLine.getShell()).thenReturn(shell);
    StyledTextComp styledTextComp = mock(StyledTextComp.class);
    when(styledTextComp.getShell()).thenReturn(shell);
    keyHandler.addHandledShell(null, shell);

    assertFalse(keyHandler.attachTo(metaSelectionLine));
    verify(metaSelectionLine, never()).addKeyListener(keyHandler);
    assertFalse(keyHandler.attachTo(styledTextComp));
    verify(styledTextComp, never()).addKeyListener(keyHandler);
  }

  @Test
  void doesNotAttachToTheTerminalWidget() {
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    Shell shell = mock(Shell.class);
    Text terminalWidget = mock(Text.class);
    when(terminalWidget.getShell()).thenReturn(shell);
    when(terminalWidget.getData(HopGuiKeyHandler.HOP_TERMINAL_WIDGET)).thenReturn(Boolean.TRUE);
    keyHandler.addHandledShell(null, shell);

    assertFalse(keyHandler.attachTo(terminalWidget));
    verify(terminalWidget, never()).addKeyListener(keyHandler);
  }

  @Test
  void separateHandlersDoNotShareParentObjects() {
    HopGuiKeyHandler first = new HopGuiKeyHandler();
    HopGuiKeyHandler second = new HopGuiKeyHandler();
    Object parent = new Object();

    first.addParentObjectToHandle(parent);

    assertTrue(first.parentObjects.contains(parent));
    assertFalse(
        second.parentObjects.contains(parent),
        "Each RAP UISession must have its own key handler parent set");
  }

  @Test
  void pipelineGraphBindsArrowKeys() {
    assertGraphBindsArrowKeys(HopGuiPipelineGraph.class);
  }

  @Test
  void workflowGraphBindsArrowKeys() {
    assertGraphBindsArrowKeys(HopGuiWorkflowGraph.class);
  }

  private void assertGraphBindsArrowKeys(Class<?> graphClass) {
    registerShortcutsLikeHopGuiEnvironment(graphClass);
    List<KeyboardShortcut> shortcuts =
        GuiRegistry.getInstance().getKeyboardShortcuts(graphClass.getName());
    assertNotNull(shortcuts, "No keyboard shortcuts registered for " + graphClass.getName());

    for (int keyCode : new int[] {SWT.ARROW_LEFT, SWT.ARROW_RIGHT, SWT.ARROW_UP, SWT.ARROW_DOWN}) {
      for (boolean shift : new boolean[] {false, true}) {
        KeyboardShortcut shortcut = findArrowShortcut(shortcuts, keyCode, shift);
        assertNotNull(
            shortcut, "No " + (shift ? "shift+" : "") + "arrow key shortcut on " + graphClass);
        // This is what HopGuiKeyHandler checks before invoking the method
        assertEquals(
            graphClass.getName(),
            shortcut.getParentClassName(),
            "Shortcut must be linked to the graph class, not to the class declaring the method");
        try {
          assertNotNull(graphClass.getMethod(shortcut.getParentMethodName()));
        } catch (NoSuchMethodException e) {
          throw new AssertionError("Method not callable on " + graphClass, e);
        }
      }
    }
  }

  private KeyboardShortcut findArrowShortcut(
      List<KeyboardShortcut> shortcuts, int keyCode, boolean shift) {
    for (KeyboardShortcut shortcut : shortcuts) {
      if (shortcut.getKeyCode() == keyCode
          && shortcut.isShift() == shift
          && !shortcut.isAlt()
          && !shortcut.isControl()
          && !shortcut.isCommand()) {
        return shortcut;
      }
    }
    return null;
  }

  /** Register the shortcuts of a class the same way HopGuiEnvironment does at startup. */
  /** A shortcut declared with an upper case letter: SWT reports the key in lower case. */
  public static class UpperCaseShortcut {
    public int diffs;

    @GuiKeyboardShortcut(control = true, key = 'D')
    @GuiOsxKeyboardShortcut(control = true, key = 'D')
    public void showDiff() {
      diffs++;
    }
  }

  @Test
  void anUpperCaseShortcutLetterMatchesTheKey() {
    UpperCaseShortcut shortcuts = new UpperCaseShortcut();
    registerShortcutsLikeHopGuiEnvironment(UpperCaseShortcut.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(shortcuts);
    try {
      keyHandler.keyPressed(keyEvent(mock(Tree.class), 'd', SWT.CONTROL));
      assertEquals(1, shortcuts.diffs, "Ctrl+D must run a shortcut declared as key = 'D'");
    } finally {
      keyHandler.removeParentObjectToHandle(shortcuts);
    }
  }

  /** Shortcuts that only apply to one tree, like the git actions of the file explorer. */
  public static class ScopedShortcuts implements IKeyboardShortcutScope {
    public Tree scope;
    public int adds;

    @GuiKeyboardShortcut(control = true, alt = true, key = 'a')
    @GuiOsxKeyboardShortcut(control = true, alt = true, key = 'a')
    public void add() {
      adds++;
    }

    @Override
    public boolean isKeyboardShortcutInScope(org.eclipse.swt.widgets.Widget widget) {
      return widget == scope;
    }
  }

  @Test
  void aScopedShortcutLeavesKeysOutsideItsScopeAlone() {
    ScopedShortcuts shortcuts = new ScopedShortcuts();
    shortcuts.scope = mock(Tree.class);
    registerShortcutsLikeHopGuiEnvironment(ScopedShortcuts.class);

    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(shortcuts);
    try {
      KeyEvent elsewhere = keyEvent(mock(Tree.class), 'a', SWT.CONTROL | SWT.ALT);
      keyHandler.keyPressed(elsewhere);
      assertEquals(0, shortcuts.adds, "The shortcut must not run outside its scope");
      assertTrue(elsewhere.doit, "A key outside the scope must not be consumed");

      KeyEvent inScope = keyEvent(shortcuts.scope, 'a', SWT.CONTROL | SWT.ALT);
      keyHandler.keyPressed(inScope);
      assertEquals(1, shortcuts.adds, "The shortcut runs in its scope");
      assertFalse(inScope.doit, "The key is consumed when the shortcut ran");
    } finally {
      keyHandler.removeParentObjectToHandle(shortcuts);
    }
  }

  private void registerShortcutsLikeHopGuiEnvironment(Class<?> guiPluginClass) {
    GuiRegistry registry = GuiRegistry.getInstance();
    if (registry.getKeyboardShortcuts(guiPluginClass.getName()) != null) {
      return; // The registry is a singleton: only register once per test run
    }
    for (Method method : findDeclaredMethods(guiPluginClass)) {
      GuiKeyboardShortcut shortcut = method.getAnnotation(GuiKeyboardShortcut.class);
      if (shortcut != null) {
        registry.addKeyboardShortcut(guiPluginClass.getName(), method, shortcut);
      }
      GuiOsxKeyboardShortcut osxShortcut = method.getAnnotation(GuiOsxKeyboardShortcut.class);
      if (osxShortcut != null) {
        registry.addKeyboardShortcut(guiPluginClass.getName(), method, osxShortcut);
      }
    }
  }

  private List<Method> findDeclaredMethods(Class<?> parentClass) {
    List<Method> methods = new ArrayList<>();
    Class<?> current = parentClass;
    while (current != null) {
      methods.addAll(List.of(current.getDeclaredMethods()));
      current = current.getSuperclass();
    }
    return methods;
  }

  private KeyEvent canvasKey(int keyCode, int stateMask) {
    return keyEvent(mock(Canvas.class), keyCode, stateMask);
  }

  private KeyEvent keyEvent(org.eclipse.swt.widgets.Widget widget, int keyCode, int stateMask) {
    Event event = new Event();
    event.widget = widget;
    event.keyCode = keyCode;
    event.stateMask = stateMask;
    event.doit = true;
    return new KeyEvent(event);
  }
}
