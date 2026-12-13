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

package org.apache.hop.core.gui.plugin.key;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Method;
import org.junit.jupiter.api.Test;

/**
 * SWT reports a letter key in lower case, so a shortcut declared with an upper case letter never
 * fired: the shortcuts of the git perspectives did nothing.
 */
class KeyboardShortcutTest {

  public static class Shortcuts {
    @GuiKeyboardShortcut(control = true, key = 'D')
    @GuiOsxKeyboardShortcut(control = true, key = 'D')
    public void upperCase() {
      // Only the annotations are tested
    }

    @GuiKeyboardShortcut(control = true, key = 'd')
    @GuiOsxKeyboardShortcut(control = true, key = 'd')
    public void lowerCase() {
      // Only the annotations are tested
    }
  }

  @Test
  void anUpperCaseLetterIsStoredInLowerCase() throws Exception {
    Method method = Shortcuts.class.getMethod("upperCase");

    assertEquals(
        'd',
        new KeyboardShortcut(method.getAnnotation(GuiKeyboardShortcut.class), method).getKeyCode());
    assertEquals(
        'd',
        new KeyboardShortcut(method.getAnnotation(GuiOsxKeyboardShortcut.class), method)
            .getKeyCode());
  }

  @Test
  void aLowerCaseLetterIsKept() throws Exception {
    Method method = Shortcuts.class.getMethod("lowerCase");

    assertEquals(
        'd',
        new KeyboardShortcut(method.getAnnotation(GuiKeyboardShortcut.class), method).getKeyCode());
  }

  @Test
  void otherKeysAreKept() {
    assertEquals('1', KeyboardShortcut.normalizeKeyCode('1'));
    assertEquals('+', KeyboardShortcut.normalizeKeyCode('+'));
    assertEquals('[', KeyboardShortcut.normalizeKeyCode('['));
    assertEquals(127, KeyboardShortcut.normalizeKeyCode(127));
    assertEquals((1 << 24) + 10, KeyboardShortcut.normalizeKeyCode((1 << 24) + 10));
  }

  @Test
  void setKeyCodeStoresALetterInLowerCase() {
    KeyboardShortcut shortcut = new KeyboardShortcut();
    shortcut.setKeyCode('F');
    assertEquals('f', shortcut.getKeyCode());
  }

  @Test
  void theDisplayedKeyStaysUpperCase() throws Exception {
    Method method = Shortcuts.class.getMethod("upperCase");
    KeyboardShortcut shortcut =
        new KeyboardShortcut(method.getAnnotation(GuiKeyboardShortcut.class), method);

    assertEquals("Ctrl+D", shortcut.toString());
  }
}
