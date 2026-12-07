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

package org.apache.hop.lint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.dnd.Clipboard;
import org.eclipse.swt.dnd.TextTransfer;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.ToolItem;
import org.eclipse.swtbot.swt.finder.waits.DefaultCondition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The copy buttons of the lint results window put the findings it shows on the clipboard.
 *
 * @see <a href="https://github.com/apache/hop/issues/8775">#8775</a>
 */
@Tag("uitest")
class LintResultsPanelCopyUiTest extends SwtBotTestBase {

  private static LintResult finding(String ruleId, String file) {
    return new LintResult(
        ruleId,
        "rule " + ruleId,
        "WARNING",
        "message " + ruleId,
        file,
        LintSourceRef.pipeline("p"),
        LintResult.Origin.LINT);
  }

  /** The toolbar, as Hop GUI registers it from the plugin's annotations. */
  @BeforeAll
  static void registerToolbar() {
    GuiRegistry registry = GuiRegistry.getInstance();
    for (Method method : LintResultsPanel.class.getMethods()) {
      GuiToolbarElement element = method.getAnnotation(GuiToolbarElement.class);
      if (element != null && registry.findGuiToolbarItem(element.root(), element.id()) == null) {
        registry.addGuiToolbarElement(
            LintResultsPanel.class.getName(),
            element,
            method,
            LintResultsPanel.class.getClassLoader());
      }
    }
  }

  @BeforeEach
  @AfterEach
  void clearResults() {
    LintResultsManager.getInstance().clearResults();
  }

  @Test
  void copyAsTextPutsTheFindingsOfTheFolderShownOnTheClipboard() {
    LintResultsManager.getInstance()
        .updateResults(
            List.of(
                finding("STRUCT-003", "/project/prod/load.hpl"),
                finding("NAMING-004", "/project/prod/sub/clean.hpl"),
                finding("DOC-001", "/project/dev/main.hwf")));
    AtomicReference<LintResultsPanel> panel = new AtomicReference<>();
    AtomicReference<String> clipboard = new AtomicReference<>();
    AtomicReference<String> status = new AtomicReference<>();

    withScene(
        shell -> {
          shell.setLayout(new FillLayout());
          shell.setSize(900, 500);
          panel.set(new LintResultsPanel(shell, SWT.NONE));
          panel.get().setFolderFilter("/project/prod");
        },
        bot ->
            onUi(
                () -> {
                  click(panel.get(), LintResultsPanel.TOOLBAR_ITEM_COPY_TEXT);
                  clipboard.set(clipboardText());
                  status.set(panel.get().getStatusLabel().getText());
                  return null;
                }));

    String copied = clipboard.get();
    assertNotNull(copied, "nothing on the clipboard");
    assertTrue(copied.contains("Total Issues: 2"), copied);
    assertTrue(copied.contains("STRUCT-003"), copied);
    assertTrue(copied.contains("NAMING-004"), copied);
    assertFalse(copied.contains("DOC-001"), "a finding outside the folder was copied: " + copied);
    assertEquals(copiedMessage(2), status.get(), "the status line says what was copied");
  }

  /**
   * A second copy shortly after the first keeps its message for its own time: the first copy's
   * timer does not put the totals back over it.
   */
  @Test
  void aSecondCopyKeepsItsMessageForItsOwnTime() {
    LintResultsManager.getInstance()
        .updateResults(List.of(finding("STRUCT-003", "/project/prod/load.hpl")));
    AtomicReference<LintResultsPanel> panel = new AtomicReference<>();
    AtomicReference<String> totals = new AtomicReference<>();
    AtomicReference<String> afterSecondCopy = new AtomicReference<>();

    withScene(
        shell -> {
          shell.setLayout(new FillLayout());
          panel.set(new LintResultsPanel(shell, SWT.NONE));
        },
        bot -> {
          totals.set(onUi(() -> panel.get().getStatusLabel().getText()));
          onUi(() -> click(panel.get(), LintResultsPanel.TOOLBAR_ITEM_COPY_TEXT));
          bot.sleep(2000);
          onUi(() -> click(panel.get(), LintResultsPanel.TOOLBAR_ITEM_COPY_JSON));
          // Past the first copy's 3 seconds, within the second's.
          bot.sleep(1500);
          afterSecondCopy.set(onUi(() -> panel.get().getStatusLabel().getText()));
          bot.waitUntil(
              new DefaultCondition() {
                @Override
                public boolean test() {
                  return totals.get().equals(onUi(() -> panel.get().getStatusLabel().getText()));
                }

                @Override
                public String getFailureMessage() {
                  return "the status line did not show the totals again";
                }
              },
              5000);
        });

    assertEquals(copiedMessage(1), afterSecondCopy.get());
  }

  @Test
  void copyAsJsonPutsAJsonReportOnTheClipboard() {
    LintResultsManager.getInstance()
        .updateResults(List.of(finding("STRUCT-003", "/project/prod/load.hpl")));
    AtomicReference<LintResultsPanel> panel = new AtomicReference<>();
    AtomicReference<String> clipboard = new AtomicReference<>();

    withScene(
        shell -> {
          shell.setLayout(new FillLayout());
          panel.set(new LintResultsPanel(shell, SWT.NONE));
        },
        bot ->
            onUi(
                () -> {
                  click(panel.get(), LintResultsPanel.TOOLBAR_ITEM_COPY_JSON);
                  clipboard.set(clipboardText());
                  return null;
                }));

    String copied = clipboard.get();
    assertNotNull(copied, "nothing on the clipboard");
    assertTrue(copied.trim().startsWith("{"), copied);
    assertTrue(copied.contains("\"ruleId\" : \"STRUCT-003\""), copied);
  }

  private static String copiedMessage(int count) {
    return BaseMessages.getString(
        LintResultsPanel.class, "LintResultsPanel.Status.Copied", String.valueOf(count));
  }

  private static Void click(LintResultsPanel panel, String id) {
    ToolItem item = panel.getToolBarWidgets().findToolItem(id);
    assertNotNull(item, "toolbar item " + id);
    item.notifyListeners(SWT.Selection, new Event());
    return null;
  }

  private static String clipboardText() {
    Clipboard clipboard = new Clipboard(Display.getCurrent());
    try {
      return (String) clipboard.getContents(TextTransfer.getInstance());
    } finally {
      clipboard.dispose();
    }
  }

  private static <T> T onUi(Supplier<T> supplier) {
    AtomicReference<T> result = new AtomicReference<>();
    Display.getDefault().syncExec(() -> result.set(supplier.get()));
    return result.get();
  }
}
