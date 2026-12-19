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

package org.apache.hop.ui.core.gui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.awt.GraphicsEnvironment;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.menu.GuiMenuItem;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** A menu element asking for a separator gets one, whether it is a leaf or a drop-down menu. */
@Tag("uitest")
class GuiMenuWidgetsSeparatorUiTest {

  private static final String ROOT = "GuiMenuWidgetsSeparatorUiTest-Menu";

  private Shell shell;

  @BeforeEach
  void createShell() {
    assumeFalse(
        GraphicsEnvironment.isHeadless(), "No display available (headless); skipping the test.");
    shell = new Shell(Display.getDefault());

    GuiRegistry registry = GuiRegistry.getInstance();
    registry.addGuiMenuItem(ROOT, menuItem("10-leaf", ROOT, false));
    registry.addGuiMenuItem(ROOT, menuItem("20-drop-down", ROOT, true));
    registry.addGuiMenuItem(ROOT, menuItem("20-drop-down-10-child", "20-drop-down", false));
    registry.addGuiMenuItem(ROOT, menuItem("30-leaf-after-separator", ROOT, true));
  }

  @AfterEach
  void disposeShell() {
    if (shell != null && !shell.isDisposed()) {
      shell.dispose();
    }
  }

  @Test
  void separatorPrecedesLeavesAndDropDownMenus() {
    Menu menu = new Menu(shell, SWT.POP_UP);
    GuiMenuWidgets widgets = new GuiMenuWidgets();

    widgets.createMenuWidgets(ROOT, shell, menu);

    assertEquals(
        List.of("10-leaf", "-", "20-drop-down", "-", "30-leaf-after-separator"), describe(menu));
  }

  @Test
  void removingADropDownMenuRemovesItsSeparator() {
    Menu menu = new Menu(shell, SWT.POP_UP);
    GuiMenuWidgets widgets = new GuiMenuWidgets();
    widgets.createMenuWidgets(ROOT, shell, menu);

    widgets.removeMenuItem("20-drop-down");

    assertEquals(List.of("10-leaf", "-", "30-leaf-after-separator"), describe(menu));
  }

  private static GuiMenuItem menuItem(String id, String parentId, boolean isAddingSeparator) {
    GuiMenuItem item = new GuiMenuItem();
    item.setRoot(ROOT);
    item.setId(id);
    item.setParentId(parentId);
    item.setLabel(id);
    item.setAddingSeparator(isAddingSeparator);
    return item;
  }

  /** The labels of the menu items, "-" for a separator. */
  private static List<String> describe(Menu menu) {
    List<String> items = new ArrayList<>();
    for (MenuItem item : menu.getItems()) {
      items.add((item.getStyle() & SWT.SEPARATOR) != 0 ? "-" : item.getText());
    }
    return items;
  }
}
