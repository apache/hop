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

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.gui.plugin.GuiPluginType;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.key.KeyboardShortcut;
import org.apache.hop.core.gui.plugin.menu.GuiMenuItem;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.security.HopSecurity;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.hopgui.file.IHopFileType;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.perspective.IHopPerspective;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;

/** This class contains the widgets for Menu Bars */
public class GuiMenuWidgets extends BaseGuiWidgets {

  /** Data key of a menu item icon that is not loaded yet, and of a menu that loads them. */
  private static final String PENDING_IMAGE = "hop.pendingMenuImage";

  private Map<String, MenuItem> menuItemMap;
  private final Map<String, MenuItem> menuSeparatorMap;
  private final Map<String, Menu> menuParentMap;
  private final Map<String, GuiMenuItem> menuDefinitionMap;
  private Map<String, KeyboardShortcut> shortcutMap;
  private Map<String, Boolean> menuEnabledMap;

  public GuiMenuWidgets() {
    super(UUID.randomUUID().toString());
    this.menuItemMap = new HashMap<>();
    this.menuSeparatorMap = new HashMap<>();
    this.menuParentMap = new HashMap<>();
    this.menuDefinitionMap = new HashMap<>();
    this.shortcutMap = new HashMap<>();
    this.menuEnabledMap = new HashMap<>();
  }

  /** Pre-create shortcut plugin instances so their shortcuts work before menu is used. */
  public void ensureShortcutPluginInstancesRegistered() {
    GuiRegistry guiRegistry = GuiRegistry.getInstance();
    PluginRegistry pluginRegistry = PluginRegistry.getInstance();
    for (String className : guiRegistry.getShortCutsMap().keySet()) {
      try {
        IPlugin plugin =
            pluginRegistry.getPlugins(GuiPluginType.class).stream()
                .filter(p -> p.getClassMap().values().contains(className))
                .findFirst()
                .orElse(null);
        if (plugin == null) {
          continue;
        }
        ClassLoader classLoader = pluginRegistry.getClassLoader(plugin);
        if (canPreRegister(classLoader, className)) {
          findGuiPluginInstance(getHopGuiId(), classLoader, className, instanceId);
        }
      } catch (Exception e) {
        LogChannel.UI.logDebug(
            "Could not pre-register shortcut plugin instance for "
                + className
                + ": "
                + e.getMessage());
      }
    }
  }

  /**
   * A shortcut owner can only be pre-created when a fresh instance is harmless. Perspectives and
   * SWT controls are created by their owner and register themselves with {@link
   * org.apache.hop.ui.hopgui.HopGuiKeyHandler} when they do: creating one here would leave a
   * second, never initialized copy behind which handles keys and menu items it has no widgets for.
   * Anything without a public no-argument constructor is created by its owner as well.
   *
   * @param classLoader the class loader of the GUI plugin
   * @param className the class owning one or more keyboard shortcuts
   * @return true if an instance can safely be created up front
   */
  static boolean canPreRegister(ClassLoader classLoader, String className) {
    try {
      Class<?> guiPluginClass = classLoader.loadClass(className);
      if (IHopPerspective.class.isAssignableFrom(guiPluginClass)
          || Control.class.isAssignableFrom(guiPluginClass)) {
        return false;
      }
      guiPluginClass.getConstructor();
      return true;
    } catch (Exception e) {
      // Can't be loaded or has no default constructor: it's created together with its owner.
      //
      return false;
    }
  }

  public void createMenuWidgets(String root, Shell shell, Menu parent) {
    // Find the GUI Elements for the given class...
    //
    GuiRegistry registry = GuiRegistry.getInstance();

    // Loop over the GUI elements and create menus all the way down...
    // We used the same ID for root and top level menu
    //
    List<GuiMenuItem> guiMenuItems = registry.findChildGuiMenuItems(root, root);
    if (guiMenuItems.isEmpty()) {
      LogChannel.UI.logError("Create menu widgets: no GUI menu items found for root: " + root);
      return;
    }

    // Sort by ID to get a stable UI
    //
    Collections.sort(guiMenuItems);

    for (GuiMenuItem guiMenuItem : guiMenuItems) {
      addMenuWidgets(root, shell, parent, guiMenuItem);
    }
  }

  private void addMenuWidgets(String root, Shell shell, Menu parentMenu, GuiMenuItem guiMenuItem) {

    if (guiMenuItem.isIgnored()) {
      return;
    }

    MenuItem menuItem;

    // With children mean: drop-down menu item
    // Without children:
    //
    List<GuiMenuItem> children =
        GuiRegistry.getInstance().findChildGuiMenuItems(root, guiMenuItem.getId());

    if (children.isEmpty()) {
      addLeafMenuWidget(parentMenu, guiMenuItem, parentMenu.getItemCount());

    } else {
      // We have a bunch of children, so we want to create a new drop-down menu in the parent menu
      //
      Menu menu = parentMenu;
      if (guiMenuItem.getId() != null) {
        // A drop-down menu item can be preceded by a separator, just like a leaf menu item
        //
        if (guiMenuItem.isAddingSeparator()) {
          MenuItem separator = new MenuItem(parentMenu, SWT.SEPARATOR);
          menuSeparatorMap.put(guiMenuItem.getId(), separator);
        }
        menuItem = new MenuItem(parentMenu, SWT.CASCADE);
        initMenuItem(menuItem, guiMenuItem);

        menu = new Menu(shell, SWT.DROP_DOWN);
        menuItem.setMenu(menu);
        menuItemMap.put(guiMenuItem.getId(), menuItem);
        menuEnabledMap.put(guiMenuItem.getId(), true);
      }

      // Sort the children as well.  It gets chaotic otherwise
      //
      Collections.sort(children);

      // Add the children to this menu...
      //
      for (GuiMenuItem child : children) {
        addMenuWidgets(root, shell, menu, child);
      }
    }
  }

  private void addLeafMenuWidget(
      Menu parentMenu, GuiMenuItem guiMenuItem, int requestedInsertionIndex) {
    int insertionIndex = Math.max(0, Math.min(requestedInsertionIndex, parentMenu.getItemCount()));
    if (guiMenuItem.isAddingSeparator()) {
      MenuItem separator = new MenuItem(parentMenu, SWT.SEPARATOR, insertionIndex++);
      menuSeparatorMap.put(guiMenuItem.getId(), separator);
    }

    MenuItem menuItem = new MenuItem(parentMenu, SWT.PUSH, insertionIndex);
    initMenuItem(menuItem, guiMenuItem);
    menuItem.setEnabled(menuEnabledMap.getOrDefault(guiMenuItem.getId(), true));

    // Call the method to which the GuiWidgetElement annotation belongs.
    //
    menuItem.addListener(
        SWT.Selection,
        e -> {
          try {
            executeMenuItem(guiMenuItem, instanceId);
          } catch (Exception ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            String msg = cause.getMessage();
            if (msg == null || msg.isEmpty()) {
              msg = cause.getClass().getSimpleName();
            }
            LogChannel.UI.logError(
                "Unable to call method "
                    + guiMenuItem.getListenerMethod()
                    + " in singleton "
                    + guiMenuItem.getListenerClassName()
                    + " : "
                    + msg,
                ex);
          }
        });

    menuItemMap.put(guiMenuItem.getId(), menuItem);
    menuParentMap.put(guiMenuItem.getId(), parentMenu);
    menuDefinitionMap.put(guiMenuItem.getId(), guiMenuItem);
    menuEnabledMap.putIfAbsent(guiMenuItem.getId(), true);
  }

  public static void executeMenuItem(GuiMenuItem guiMenuItem, String instanceId) throws Exception {
    Object parentObject =
        findGuiPluginInstance(
            guiMenuItem.getClassLoader(), guiMenuItem.getListenerClassName(), instanceId);
    Method menuMethod = parentObject.getClass().getMethod(guiMenuItem.getListenerMethod());
    menuMethod.invoke(parentObject);
  }

  /**
   * Initializes a menu item by setting its properties such as label, image, shortcuts, and tooltip
   * based on the corresponding GuiMenuItem instance.
   *
   * @param menuItem The MenuItem object that needs to be initialized.
   * @param guiMenuItem The GuiMenuItem containing configuration data for the menu item.
   */
  private void initMenuItem(MenuItem menuItem, GuiMenuItem guiMenuItem) {
    // Set label
    menuItem.setText(Const.NVL(guiMenuItem.getLabel(), ""));

    // Set image: loaded when the menu is first shown, most menus are never opened in a session
    if (StringUtils.isNotEmpty(guiMenuItem.getImage())) {
      menuItem.setData(PENDING_IMAGE, guiMenuItem);
      Menu menu = menuItem.getParent();
      if (menu.getData(PENDING_IMAGE) == null) {
        menu.setData(PENDING_IMAGE, Boolean.TRUE);
        menu.addListener(SWT.Show, e -> loadPendingImages(menu));
      }
    }

    // See if there's a shortcut worth mentioning...
    //
    KeyboardShortcut shortcut =
        GuiRegistry.getInstance()
            .findKeyboardShortcut(
                guiMenuItem.getListenerClassName(), guiMenuItem.getListenerMethod(), Const.isOSX());
    if (shortcut != null) {
      appendShortCut(menuItem, shortcut);
      // Do not set menu accelerators; keyboard shortcuts are handled only by HopGuiKeyHandler
      // so the correct context (focus) is used. Menu still shows shortcut text for discoverability.
      shortcutMap.put(guiMenuItem.getId(), shortcut);
    }

    // Set tooltip if available and not in web environment
    if (StringUtils.isNotEmpty(guiMenuItem.getToolTip())
        && !EnvironmentUtils.getInstance().isWeb()) {
      menuItem.setToolTipText(guiMenuItem.getToolTip());
    }
  }

  private static void loadPendingImages(Menu menu) {
    for (MenuItem item : menu.getItems()) {
      getImage(item);
    }
  }

  /**
   * The image of a menu item. Images of the items built here are loaded when their menu is first
   * shown, or by this method.
   *
   * @param menuItem the menu item
   * @return its image, or null
   */
  public static Image getImage(MenuItem menuItem) {
    if (menuItem.getData(PENDING_IMAGE) instanceof GuiMenuItem guiMenuItem) {
      menuItem.setData(PENDING_IMAGE, null);
      menuItem.setImage(
          GuiResource.getInstance()
              .getImage(
                  guiMenuItem.getImage(),
                  guiMenuItem.getClassLoader(),
                  ConstUi.SMALL_ICON_SIZE,
                  ConstUi.SMALL_ICON_SIZE));
    }
    return menuItem.getImage();
  }

  public static void appendShortCut(MenuItem menuItem, KeyboardShortcut shortcut) {
    menuItem.setText(menuItem.getText() + "\t" + getShortcutString(shortcut));
  }

  public static int getAccelerator(KeyboardShortcut shortcut) {
    int a = 0;
    a += shortcut.getKeyCode();
    if (shortcut.isControl()) {
      a += SWT.CONTROL;
    }
    if (shortcut.isShift()) {
      a += SWT.SHIFT;
    }
    if (shortcut.isAlt()) {
      a += SWT.ALT;
    }
    if (shortcut.isCommand()) {
      a += SWT.COMMAND;
    }
    return a;
  }

  public static String getShortcutString(KeyboardShortcut shortcut) {
    return ShortcutDisplayUtil.getShortcutDisplayString(shortcut);
  }

  /**
   * Find the menu item with the given ID
   *
   * @param id The ID to look for
   * @return The menu item or null if nothing is found
   */
  public MenuItem findMenuItem(String id) {
    return menuItemMap.get(id);
  }

  /** Find the menu item with the given ID and remove it together with its owned separator. */
  public void removeMenuItem(String id) {
    menuEnabledMap.put(id, false);
    disposeMenuItem(id);
  }

  private void disposeMenuItem(String id) {
    MenuItem menuItem = menuItemMap.remove(id);
    MenuItem separator = menuSeparatorMap.remove(id);
    if (separator != null && !separator.isDisposed()) {
      separator.dispose();
    }
    if (menuItem != null && !menuItem.isDisposed()) {
      menuItem.dispose();
    }
  }

  /**
   * Show or hide a leaf menu item. RAP's SWT MenuItem does not expose setVisible, so hidden items
   * are disposed and recreated from their registered definition when they become available again.
   *
   * @param id the menu item ID
   * @param visible whether the item should be present in the menu
   */
  public void setMenuItemVisible(String id, boolean visible) {
    MenuItem menuItem = menuItemMap.get(id);
    if (!visible) {
      disposeMenuItem(id);
      return;
    }
    if (menuItem != null && !menuItem.isDisposed()) {
      return;
    }

    GuiMenuItem definition = menuDefinitionMap.get(id);
    Menu parentMenu = menuParentMap.get(id);
    if (definition == null || parentMenu == null || parentMenu.isDisposed()) {
      return;
    }
    addLeafMenuWidget(parentMenu, definition, findInsertionIndex(parentMenu, definition));
  }

  private int findInsertionIndex(Menu parentMenu, GuiMenuItem definition) {
    GuiMenuItem nextDefinition = null;
    MenuItem nextMenuItem = null;
    for (Map.Entry<String, MenuItem> entry : menuItemMap.entrySet()) {
      MenuItem candidate = entry.getValue();
      GuiMenuItem candidateDefinition = menuDefinitionMap.get(entry.getKey());
      if (candidate == null
          || candidate.isDisposed()
          || candidate.getParent() != parentMenu
          || candidateDefinition == null
          || candidateDefinition.compareTo(definition) <= 0) {
        continue;
      }
      if (nextDefinition == null || candidateDefinition.compareTo(nextDefinition) < 0) {
        nextDefinition = candidateDefinition;
        nextMenuItem = candidate;
      }
    }
    if (nextMenuItem == null) {
      return parentMenu.getItemCount();
    }
    MenuItem separator = menuSeparatorMap.get(nextDefinition.getId());
    return parentMenu.indexOf(
        separator != null && !separator.isDisposed() ? separator : nextMenuItem);
  }

  public KeyboardShortcut findKeyboardShortcut(String id) {
    return shortcutMap.get(id);
  }

  /**
   * Find the menu item with the given ID. If we find it we enable or disable it.
   *
   * @param id The ID to look for
   * @param enabled true if the item needs to be enabled.
   * @return The menu item or null if nothing is found
   */
  public MenuItem enableMenuItem(String id, boolean enabled) {
    MenuItem menuItem = menuItemMap.get(id);
    if (menuItem != null && !menuItem.isDisposed()) {
      menuItem.setEnabled(enabled);
    }
    menuEnabledMap.put(id, enabled);
    return menuItem;
  }

  /**
   * Find the menu item with the given ID. Check the capability in the given file type Enable or
   * disable accordingly.
   *
   * @param fileType
   * @param id The ID of the widget to look for
   * @param permission
   * @return The menu item or null if nothing is found
   */
  public MenuItem enableMenuItem(IHopFileType fileType, String id, String permission) {
    return enableMenuItem(fileType, null, id, permission, true);
  }

  public MenuItem enableMenuItem(
      IHopFileType fileType, IHopFileTypeHandler handler, String id, String permission) {
    return enableMenuItem(fileType, handler, id, permission, true);
  }

  /**
   * Find the menu item with the given ID. Check the capability in the given file type Enable or
   * disable accordingly.
   *
   * @param fileType
   * @param id The ID of the widget to look for
   * @param permission
   * @param active The state if the permission is available
   * @return The menu item or null if nothing is found
   */
  public MenuItem enableMenuItem(
      IHopFileType fileType, String id, String permission, boolean active) {
    return enableMenuItem(fileType, null, id, permission, active);
  }

  /**
   * Enable or disable menu item based on capability. When handler is non-null, uses handler's
   * hasCapability (so handlers can disable e.g. Save for binary raw view); otherwise uses file
   * type.
   */
  public MenuItem enableMenuItem(
      IHopFileType fileType,
      IHopFileTypeHandler handler,
      String id,
      String permission,
      boolean active) {
    MenuItem menuItem = menuItemMap.get(id);
    boolean hasCapability =
        handler != null ? handler.hasCapability(permission) : fileType.hasCapability(permission);
    // File-type capability AND runtime state AND session RBAC (Hop Web roles)
    boolean enable = hasCapability && active && HopSecurity.allowsCapability(permission);
    if (menuItem != null && !menuItem.isDisposed() && enable != menuItem.isEnabled()) {
      menuItem.setEnabled(enable);
    }
    menuEnabledMap.put(id, enable);
    return menuItem;
  }

  /**
   * Gets menuItemMap
   *
   * @return value of menuItemMap
   */
  public Map<String, MenuItem> getMenuItemMap() {
    return menuItemMap;
  }

  /**
   * @param menuItemMap The menuItemMap to set
   */
  public void setMenuItemMap(Map<String, MenuItem> menuItemMap) {
    this.menuItemMap = menuItemMap;
  }

  /**
   * Gets shortcutMap
   *
   * @return value of shortcutMap
   */
  public Map<String, KeyboardShortcut> getShortcutMap() {
    return shortcutMap;
  }

  /**
   * Sets shortcutMap
   *
   * @param shortcutMap value of shortcutMap
   */
  public void setShortcutMap(Map<String, KeyboardShortcut> shortcutMap) {
    this.shortcutMap = shortcutMap;
  }

  /**
   * Gets menuEnabledMap
   *
   * @return value of menuEnabledMap
   */
  public Map<String, Boolean> getMenuEnabledMap() {
    return menuEnabledMap;
  }

  /**
   * Sets menuEnabledMap
   *
   * @param menuEnabledMap value of menuEnabledMap
   */
  public void setMenuEnabledMap(Map<String, Boolean> menuEnabledMap) {
    this.menuEnabledMap = menuEnabledMap;
  }
}
