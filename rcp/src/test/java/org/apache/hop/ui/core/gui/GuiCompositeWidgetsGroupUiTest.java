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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("uitest")
class GuiCompositeWidgetsGroupUiTest extends SwtBotTestBase {

  private static final String FLAT_PARENT = "GuiCompositeWidgetsGroupUiTest-flat";
  private static final String GROUPED_PARENT = "GuiCompositeWidgetsGroupUiTest-grouped";
  private static final String BOXES_PARENT = "GuiCompositeWidgetsGroupUiTest-boxes";
  private static final String SINGLE_BOX_PARENT = "GuiCompositeWidgetsGroupUiTest-single-box";
  private static final String UNEVEN_PARENT = "GuiCompositeWidgetsGroupUiTest-uneven";
  private static final String NUMERIC_PARENT = "GuiCompositeWidgetsGroupUiTest-numeric";

  @BeforeAll
  static void registerSampleWidgets() {
    register(FlatSample.class);
    register(GroupedSample.class);
    register(BoxesSample.class);
    register(SingleBoxSample.class);
    register(UnevenBoxesSample.class);
    register(NumericSample.class);
  }

  @Test
  void ungroupedWidgetsStayOnAFlatForm() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      FlatSample source = new FlatSample();
      source.setName("alpha");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, FLAT_PARENT, null);
      widgets.setWidgetsContents(source, shell, FLAT_PARENT);

      assertEquals(0, countTabFolders(shell));
      assertNotNull(widgets.getWidgetsMap().get("name"));

      source.setName("beta");
      widgets.setWidgetsContents(source, shell, FLAT_PARENT);
      widgets.getWidgetsContents(source, FLAT_PARENT);
      assertEquals("beta", source.getName());
      assertNull(source.getNote());
    } finally {
      shell.dispose();
    }
  }

  /**
   * A text widget reads back a String. int and long setters must receive the number; String not.
   */
  @Test
  void textWidgetsRoundTripIntAndLongButNotStringAsNumber() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      NumericSample source = new NumericSample();
      source.setCount(5);
      source.setLimit(9L);
      source.setName("kept");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, NUMERIC_PARENT, null);
      widgets.setWidgetsContents(source, shell, NUMERIC_PARENT);

      TextVar count = (TextVar) widgets.getWidgetsMap().get("count");
      TextVar limit = (TextVar) widgets.getWidgetsMap().get("limit");
      TextVar name = (TextVar) widgets.getWidgetsMap().get("name");
      assertEquals("5", count.getText());
      assertEquals("9", limit.getText());

      count.setText("42");
      limit.setText("100");
      name.setText("42");
      widgets.getWidgetsContents(source, NUMERIC_PARENT);
      assertEquals(42, source.getCount());
      assertEquals(100L, source.getLimit());
      assertEquals(
          "42", source.getName(), "a String setter must keep the text, not a parsed number");

      count.setText("nope");
      limit.setText("");
      widgets.getWidgetsContents(source, NUMERIC_PARENT);
      assertEquals(0, source.getCount(), "an unparsable int falls back to 0");
      assertEquals(0L, source.getLimit(), "an empty long falls back to 0");
      assertEquals("42", source.getName());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void flatWidgetsInScrolledCompositeUpdateMinSize() {
    Shell shell = new Shell(display);
    shell.setLayout(new FillLayout());
    try {
      ScrolledComposite scrolled = new ScrolledComposite(shell, SWT.V_SCROLL | SWT.H_SCROLL);
      scrolled.setLayout(new FillLayout());
      Composite content = new Composite(scrolled, SWT.NONE);
      content.setLayout(new FormLayout());
      scrolled.setContent(content);
      scrolled.setExpandHorizontal(true);
      scrolled.setExpandVertical(true);

      assertEquals(0, scrolled.getMinHeight());

      FlatSample source = new FlatSample();
      source.setName("alpha");
      source.setNote("beta");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, content, FLAT_PARENT, null);
      widgets.setWidgetsContents(source, content, FLAT_PARENT);

      assertTrue(scrolled.getMinHeight() > 0, "ScrolledComposite minimum height should be updated");
      assertTrue(scrolled.getMinWidth() > 0, "ScrolledComposite minimum width should be updated");
    } finally {
      shell.dispose();
    }
  }

  @Test
  void emptyTextWidgetLeavesNullFieldNull() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      FlatSample source = new FlatSample();
      source.setName("alpha");
      assertNull(source.getNote());

      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, FLAT_PARENT, null);
      widgets.setWidgetsContents(source, shell, FLAT_PARENT);
      widgets.getWidgetsContents(source, FLAT_PARENT);
      assertNull(source.getNote());

      TextVar note = (TextVar) widgets.getWidgetsMap().get("note");
      assertNotNull(note);
      note.setText("typed");
      widgets.getWidgetsContents(source, FLAT_PARENT);
      assertEquals("typed", source.getNote());

      note.setText("");
      widgets.getWidgetsContents(source, FLAT_PARENT);
      assertEquals("", source.getNote());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void groupedWidgetsOpenOnTabsAndRoundTripValues() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      GroupedSample source = new GroupedSample();
      source.setFirst("one");
      source.setSecond("two");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, GROUPED_PARENT, null);
      widgets.setWidgetsContents(source, shell, GROUPED_PARENT);

      CTabFolder folder = findTabFolder(shell);
      assertNotNull(folder);
      assertEquals(2, folder.getItemCount());
      assertEquals("First tab", folder.getItem(0).getText().trim());
      assertEquals("Second tab", folder.getItem(1).getText().trim());
      assertFalse(folder.getItem(0).getControl() instanceof Label);

      source.setFirst("uno");
      source.setSecond("dos");
      widgets.setWidgetsContents(source, shell, GROUPED_PARENT);
      widgets.getWidgetsContents(source, GROUPED_PARENT);
      assertEquals("uno", source.getFirst());
      assertEquals("dos", source.getSecond());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void extraGroupBecomesAnotherTab() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      GroupedSample source = new GroupedSample();
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.registerExtraGroup("Extra", "30", null, parent -> new Label(parent, 0).setText("x"));
      widgets.createCompositeWidgets(source, null, shell, GROUPED_PARENT, null);

      CTabFolder folder = findTabFolder(shell);
      assertNotNull(folder);
      assertEquals(3, folder.getItemCount());
      assertEquals("Extra", folder.getItem(2).getText().trim());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void extraGroupOnUngroupedFieldsKeepsThemOnAGeneralTab() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      FlatSample source = new FlatSample();
      source.setName("kept");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.registerExtraGroup("Extra", "30", null, parent -> new Label(parent, 0).setText("x"));
      widgets.createCompositeWidgets(source, null, shell, FLAT_PARENT, null);
      widgets.setWidgetsContents(source, shell, FLAT_PARENT);

      CTabFolder folder = findTabFolder(shell);
      assertNotNull(folder);
      assertEquals(2, folder.getItemCount());
      assertEquals("General", folder.getItem(0).getText().trim());
      assertEquals("Extra", folder.getItem(1).getText().trim());
      assertNotNull(widgets.getWidgetsMap().get("name"));

      source.setName("still-there");
      widgets.setWidgetsContents(source, shell, FLAT_PARENT);
      widgets.getWidgetsContents(source, FLAT_PARENT);
      assertEquals("still-there", source.getName());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void hidingAFieldOnOneTabDoesNotCollapseAnotherTab() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      GroupedSample source = new GroupedSample();
      source.setFirst("one");
      source.setSecond("two");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, GROUPED_PARENT, null);
      widgets.setWidgetsContents(source, shell, GROUPED_PARENT);

      Control first = widgets.getWidgetsMap().get("first");
      Control second = widgets.getWidgetsMap().get("second");
      assertNotNull(first);
      assertNotNull(second);
      assertNotEquals(first.getParent(), second.getParent());

      widgets.setWidgetsHidden(source, Set.of("first"));

      assertFalse(first.getVisible());
      assertTrue(second.getVisible());
      assertInstanceOf(FormData.class, second.getLayoutData());
      FormData secondData = (FormData) second.getLayoutData();
      assertTrue(secondData.height == -1 || secondData.height > 0);

      source.setSecond("dos");
      widgets.setWidgetsContents(source, shell, GROUPED_PARENT);
      widgets.getWidgetsContents(source, GROUPED_PARENT);
      assertEquals("dos", source.getSecond());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void boxedWidgetsAreGroupsThatScrollAndRoundTripValues() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      BoxesSample source = new BoxesSample();
      source.setFirst("one");
      source.setSecond("two");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, BOXES_PARENT, null);
      widgets.setWidgetsContents(source, shell, BOXES_PARENT);

      assertNull(findTabFolderDeep(shell));
      List<Group> groups = findGroups(shell);
      assertEquals(2, groups.size());
      assertEquals("First box", groups.get(0).getText());
      assertEquals("Second box", groups.get(1).getText());

      Control first = widgets.getWidgetsMap().get("first");
      Control second = widgets.getWidgetsMap().get("second");
      assertNotNull(first);
      assertNotNull(second);
      assertInstanceOf(ScrolledComposite.class, first.getParent().getParent());
      assertInstanceOf(ScrolledComposite.class, second.getParent().getParent());
      assertEquals(groups.get(0), first.getParent().getParent().getParent());
      assertEquals(groups.get(1), second.getParent().getParent().getParent());

      source.setFirst("uno");
      source.setSecond("dos");
      widgets.setWidgetsContents(source, shell, BOXES_PARENT);
      widgets.getWidgetsContents(source, BOXES_PARENT);
      assertEquals("uno", source.getFirst());
      assertEquals("dos", source.getSecond());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void extraGroupBecomesAnotherBox() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      BoxesSample source = new BoxesSample();
      Label[] created = new Label[1];
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.registerExtraGroup(
          "Extra", "30", null, parent -> created[0] = new Label(parent, SWT.NONE));
      widgets.createCompositeWidgets(source, null, shell, BOXES_PARENT, null);

      assertNull(findTabFolderDeep(shell));
      List<Group> groups = findGroups(shell);
      assertEquals(3, groups.size());
      assertEquals("Extra", groups.get(2).getText());
      assertNotNull(created[0]);
      assertInstanceOf(ScrolledComposite.class, created[0].getParent().getParent());
      assertEquals(groups.get(2), created[0].getParent().getParent().getParent());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void boxesKeepTheHeightOfTheirFields() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      Label header = new Label(shell, SWT.LEFT);
      header.setText("Header");
      FormData fdHeader = new FormData();
      fdHeader.left = new FormAttachment(0, 0);
      fdHeader.top = new FormAttachment(0, 0);
      fdHeader.right = new FormAttachment(100, 0);
      header.setLayoutData(fdHeader);

      Button ok = new Button(shell, SWT.PUSH);
      ok.setText("OK");
      FormData fdOk = new FormData();
      fdOk.right = new FormAttachment(100, 0);
      fdOk.bottom = new FormAttachment(100, 0);
      ok.setLayoutData(fdOk);

      GuiCompositeWidgets.addScrolledComposite(
          shell, new Variables(), header, ok, UNEVEN_PARENT, new UnevenBoxesSample());
      shell.setSize(900, 650);
      shell.layout(true, true);

      List<Group> groups = findGroups(shell);
      assertEquals(2, groups.size());
      Group tall = groups.get(0);
      Group shortBox = groups.get(1);
      assertEquals("Tall", tall.getText());
      assertEquals("Short", shortBox.getText());

      Composite stack = tall.getParent();
      int width = Math.max(stack.getClientArea().width, 1);
      int tallPreferred = tall.computeSize(width, SWT.DEFAULT).y;
      int shortPreferred = shortBox.computeSize(width, SWT.DEFAULT).y;
      int stackPreferred = stack.computeSize(width, SWT.DEFAULT).y;
      assertTrue(
          tallPreferred > shortPreferred, "tall " + tallPreferred + " short " + shortPreferred);
      assertTrue(
          stackPreferred < tallPreferred * 2, "stack " + stackPreferred + " tall " + tallPreferred);
      assertTrue(
          stackPreferred >= tallPreferred + shortPreferred - 4,
          "stack " + stackPreferred + " tall " + tallPreferred + " short " + shortPreferred);

      int gap = tall.getBounds().height - shortBox.getBounds().height;
      int preferredGap = tallPreferred - shortPreferred;
      assertTrue(Math.abs(gap - preferredGap) <= 2, "gap " + gap + " preferredGap " + preferredGap);
      assertTrue(tall.getBounds().y + tall.getBounds().height <= shortBox.getBounds().y);
      assertEquals(
          stack.getClientArea().height, shortBox.getBounds().y + shortBox.getBounds().height);

      int contentHeight = stack.getParent().getSize().y;
      assertTrue(
          contentHeight < tall.getBounds().height * 2,
          "content " + contentHeight + " tall " + tall.getBounds().height);
    } finally {
      shell.dispose();
    }
  }

  @Test
  void squeezedBoxScrollsInsideItself() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    shell.setSize(500, 400);
    try {
      Composite host = new Composite(shell, SWT.NONE);
      host.setLayout(new FormLayout());
      FormData fdHost = new FormData();
      fdHost.left = new FormAttachment(0, 0);
      fdHost.top = new FormAttachment(0, 0);
      fdHost.right = new FormAttachment(100, 0);
      host.setLayoutData(fdHost);

      new GuiCompositeWidgets(new Variables())
          .createCompositeWidgets(new UnevenBoxesSample(), null, host, UNEVEN_PARENT, null);

      Group tall = findGroups(host).get(0);
      Composite stack = tall.getParent();
      int preferred = stack.computeSize(480, SWT.DEFAULT).y;
      assertTrue(preferred > 80, "preferred " + preferred);
      fdHost.height = Math.max(40, preferred / 2);
      shell.layout(true, true);

      assertTrue(tall.getBounds().height > 0, "box " + tall.getBounds().height);
      assertTrue(
          tall.getBounds().height < tall.computeSize(480, SWT.DEFAULT).y,
          "box " + tall.getBounds().height);
      ScrolledComposite inner = (ScrolledComposite) tall.getChildren()[0];
      assertTrue(
          inner.getClientArea().height < inner.getMinHeight(),
          "client " + inner.getClientArea().height + " min " + inner.getMinHeight());
    } finally {
      shell.dispose();
    }
  }

  @Test
  void fittedBoxesLeaveRoomForControlsUnderThem() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    shell.setSize(700, 600);
    try {
      Label header = new Label(shell, SWT.LEFT);
      header.setText("Header");
      FormData fdHeader = new FormData();
      fdHeader.left = new FormAttachment(0, 0);
      fdHeader.top = new FormAttachment(0, 0);
      fdHeader.right = new FormAttachment(100, 0);
      header.setLayoutData(fdHeader);

      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(new SingleBoxSample(), null, shell, SINGLE_BOX_PARENT, header);
      Control host = widgets.fitContainerToContent();
      assertNotNull(host);
      assertInstanceOf(FormData.class, host.getLayoutData());
      FormData hostData = (FormData) host.getLayoutData();
      assertNull(hostData.bottom, "the box column must stop stretching to the parent bottom");
      assertTrue(hostData.height > 0, "height " + hostData.height);

      Label below = new Label(shell, SWT.LEFT);
      below.setText("Samplers");
      FormData fdBelow = new FormData();
      fdBelow.left = new FormAttachment(0, 0);
      fdBelow.top = new FormAttachment(host, 8);
      below.setLayoutData(fdBelow);

      shell.layout(true, true);

      Rectangle hostBounds = host.getBounds();
      Rectangle belowBounds = below.getBounds();
      Rectangle box = findGroups(shell).get(0).getBounds();
      assertTrue(hostBounds.height < 400, "host " + hostBounds.height);
      assertTrue(
          belowBounds.y >= hostBounds.y + hostBounds.height,
          "below " + belowBounds.y + " host " + hostBounds);
      assertTrue(box.y + box.height <= belowBounds.y + 2, "box " + box + " below " + belowBounds.y);
      assertTrue(
          hostBounds.y + hostBounds.height < shell.getClientArea().height - 50,
          "host " + hostBounds + " client " + shell.getClientArea().height);
    } finally {
      shell.dispose();
    }
  }

  @Test
  void singleBoxFillsTheSpaceBetweenHeaderAndButtons() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    shell.setSize(500, 400);
    try {
      Label header = new Label(shell, SWT.LEFT);
      header.setText("Header");
      FormData fdHeader = new FormData();
      fdHeader.left = new FormAttachment(0, 0);
      fdHeader.top = new FormAttachment(0, 0);
      fdHeader.right = new FormAttachment(100, 0);
      header.setLayoutData(fdHeader);

      Button ok = new Button(shell, SWT.PUSH);
      ok.setText("OK");
      FormData fdOk = new FormData();
      fdOk.right = new FormAttachment(100, 0);
      fdOk.bottom = new FormAttachment(100, 0);
      ok.setLayoutData(fdOk);

      SingleBoxSample source = new SingleBoxSample();
      source.setName("alpha");
      GuiCompositeWidgets.addScrolledComposite(
          shell, new Variables(), header, ok, SINGLE_BOX_PARENT, source);
      shell.layout(true, true);

      List<Group> groups = findGroups(shell);
      assertEquals(1, groups.size());
      assertEquals("Only", groups.get(0).getText());
      assertNull(findTabFolderDeep(shell));

      Rectangle box = absoluteBounds(groups.get(0));
      Rectangle headerBounds = absoluteBounds(header);
      Rectangle okBounds = absoluteBounds(ok);
      assertTrue(box.y >= headerBounds.y + headerBounds.height);
      assertTrue(box.y + box.height <= okBounds.y);
      int band = okBounds.y - (headerBounds.y + headerBounds.height);
      assertTrue(band > 0);
      assertTrue(box.height * 100 / band >= 60);
    } finally {
      shell.dispose();
    }
  }

  @Test
  void hidingAFieldInOneBoxShrinksThatBoxOnly() {
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    try {
      BoxesSample source = new BoxesSample();
      source.setFirst("one");
      source.setSecond("two");
      GuiCompositeWidgets widgets = new GuiCompositeWidgets(new Variables());
      widgets.createCompositeWidgets(source, null, shell, BOXES_PARENT, null);
      widgets.setWidgetsContents(source, shell, BOXES_PARENT);

      Control first = widgets.getWidgetsMap().get("first");
      Control second = widgets.getWidgetsMap().get("second");
      assertNotNull(first);
      assertNotNull(second);
      ScrolledComposite firstScroll = (ScrolledComposite) first.getParent().getParent();
      ScrolledComposite secondScroll = (ScrolledComposite) second.getParent().getParent();
      int firstMinBefore = firstScroll.getMinHeight();
      int secondMinBefore = secondScroll.getMinHeight();

      widgets.setWidgetsHidden(source, Set.of("first"));

      assertFalse(first.getVisible());
      assertTrue(second.getVisible());
      assertInstanceOf(FormData.class, second.getLayoutData());
      FormData secondData = (FormData) second.getLayoutData();
      assertTrue(secondData.height == -1 || secondData.height > 0);
      assertTrue(firstScroll.getMinHeight() < firstMinBefore);
      assertEquals(secondMinBefore, secondScroll.getMinHeight());

      source.setSecond("dos");
      widgets.setWidgetsContents(source, shell, BOXES_PARENT);
      widgets.getWidgetsContents(source, BOXES_PARENT);
      assertEquals("dos", source.getSecond());
    } finally {
      shell.dispose();
    }
  }

  private static void register(Class<?> type) {
    GuiRegistry registry = GuiRegistry.getInstance();
    String parentId = null;
    for (Field field : type.getDeclaredFields()) {
      GuiWidgetElement element = field.getAnnotation(GuiWidgetElement.class);
      if (element != null) {
        parentId = element.parentId();
        break;
      }
    }
    if (parentId == null || registry.findGuiElements(type.getName(), parentId) != null) {
      return;
    }
    for (Field field : type.getDeclaredFields()) {
      GuiWidgetElement element = field.getAnnotation(GuiWidgetElement.class);
      if (element != null) {
        registry.addGuiWidgetElement(type.getName(), element, field);
      }
    }
  }

  private static CTabFolder findTabFolder(Composite parent) {
    for (Control child : parent.getChildren()) {
      if (child instanceof CTabFolder folder) {
        return folder;
      }
    }
    return null;
  }

  private static int countTabFolders(Composite parent) {
    int count = 0;
    for (Control child : parent.getChildren()) {
      if (child instanceof CTabFolder) {
        count++;
      }
    }
    return count;
  }

  private static CTabFolder findTabFolderDeep(Composite parent) {
    for (Control child : parent.getChildren()) {
      if (child instanceof CTabFolder folder) {
        return folder;
      }
      if (child instanceof Composite composite) {
        CTabFolder nested = findTabFolderDeep(composite);
        if (nested != null) {
          return nested;
        }
      }
    }
    return null;
  }

  private static List<Group> findGroups(Composite parent) {
    List<Group> groups = new ArrayList<>();
    collectGroups(parent, groups);
    return groups;
  }

  private static void collectGroups(Composite parent, List<Group> groups) {
    for (Control child : parent.getChildren()) {
      if (child instanceof Group group) {
        groups.add(group);
      }
      if (child instanceof Composite composite) {
        collectGroups(composite, groups);
      }
    }
  }

  private static Rectangle absoluteBounds(Control control) {
    Rectangle bounds = control.getBounds();
    Point origin = control.getParent().toDisplay(bounds.x, bounds.y);
    return new Rectangle(origin.x, origin.y, bounds.width, bounds.height);
  }

  @GuiPlugin
  @Getter
  @Setter
  public static class NumericSample {
    @GuiWidgetElement(
        id = "count",
        parentId = NUMERIC_PARENT,
        type = GuiElementType.TEXT,
        label = "Count")
    private int count;

    @GuiWidgetElement(
        id = "limit",
        parentId = NUMERIC_PARENT,
        type = GuiElementType.TEXT,
        label = "Limit")
    private long limit;

    @GuiWidgetElement(
        id = "name",
        parentId = NUMERIC_PARENT,
        type = GuiElementType.TEXT,
        label = "Name")
    private String name;
  }

  @GuiPlugin
  @Getter
  @Setter
  public static class FlatSample {
    @GuiWidgetElement(
        id = "name",
        parentId = FLAT_PARENT,
        type = GuiElementType.TEXT,
        label = "Name")
    private String name;

    @GuiWidgetElement(
        id = "note",
        parentId = FLAT_PARENT,
        type = GuiElementType.TEXT,
        label = "Note")
    private String note;
  }

  @GuiPlugin
  @Getter
  @Setter
  public static class GroupedSample {
    @GuiWidgetElement(
        id = "first",
        parentId = GROUPED_PARENT,
        type = GuiElementType.TEXT,
        label = "First",
        group = "First tab",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.TABS)
    private String first;

    @GuiWidgetElement(
        id = "second",
        parentId = GROUPED_PARENT,
        type = GuiElementType.TEXT,
        label = "Second",
        group = "Second tab",
        groupOrder = "20",
        groupType = GuiWidgetGroupType.TABS)
    private String second;
  }

  @GuiPlugin
  @Getter
  @Setter
  public static class BoxesSample {
    @GuiWidgetElement(
        id = "first",
        parentId = BOXES_PARENT,
        type = GuiElementType.TEXT,
        label = "First",
        group = "First box",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.BOXES)
    private String first;

    @GuiWidgetElement(
        id = "second",
        parentId = BOXES_PARENT,
        type = GuiElementType.TEXT,
        label = "Second",
        group = "Second box",
        groupOrder = "20",
        groupType = GuiWidgetGroupType.BOXES)
    private String second;
  }

  @GuiPlugin
  @Getter
  @Setter
  public static class SingleBoxSample {
    @GuiWidgetElement(
        id = "name",
        parentId = SINGLE_BOX_PARENT,
        type = GuiElementType.TEXT,
        label = "Name",
        group = "Only",
        groupType = GuiWidgetGroupType.BOXES)
    private String name;
  }

  /** Four fields in one box and one field in the other. */
  @GuiPlugin
  @Getter
  @Setter
  public static class UnevenBoxesSample {
    @GuiWidgetElement(
        id = "a",
        parentId = UNEVEN_PARENT,
        type = GuiElementType.TEXT,
        label = "A",
        group = "Tall",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.BOXES)
    private String a;

    @GuiWidgetElement(
        id = "b",
        parentId = UNEVEN_PARENT,
        type = GuiElementType.TEXT,
        label = "B",
        group = "Tall",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.BOXES)
    private String b;

    @GuiWidgetElement(
        id = "c",
        parentId = UNEVEN_PARENT,
        type = GuiElementType.TEXT,
        label = "C",
        group = "Tall",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.BOXES)
    private String c;

    @GuiWidgetElement(
        id = "d",
        parentId = UNEVEN_PARENT,
        type = GuiElementType.TEXT,
        label = "D",
        group = "Tall",
        groupOrder = "10",
        groupType = GuiWidgetGroupType.BOXES)
    private String d;

    @GuiWidgetElement(
        id = "only",
        parentId = UNEVEN_PARENT,
        type = GuiElementType.TEXT,
        label = "Only",
        group = "Short",
        groupOrder = "20",
        groupType = GuiWidgetGroupType.BOXES)
    private String only;
  }
}
