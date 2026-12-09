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

package org.apache.hop.ui.core.widget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/** On macOS the shortcut of a menu item is written with the symbols of the Mac keyboard. */
class OsHelperMenuItemTextTest {

  private static String onMac(String text) {
    try (MockedStatic<OsHelper> osHelper = mockStatic(OsHelper.class, CALLS_REAL_METHODS)) {
      osHelper.when(OsHelper::isMac).thenReturn(true);
      return OsHelper.customizeMenuitemText(text);
    }
  }

  @Test
  void modifierKeysBecomeMacSymbols() {
    assertEquals("Select All\t \u2318A", onMac("Select All\tCTRL-A"));
    assertEquals("Redo\t \u2318\u21E7Z", onMac("Redo\tCtrl+Shift+Z"));
    assertEquals("Move\t \u2325\u2191", onMac("Move\tAlt-Up"));
  }

  @Test
  void otherNamedKeysBecomeMacSymbols() {
    assertEquals("Close\t \u238B", onMac("Close\tEsc"));
    assertEquals("Delete\t \u2326", onMac("Delete\tDel"));
    assertEquals("Step\t \u2193\u2190\u2192", onMac("Step\tDown+Left+Right"));
  }

  @Test
  void textWithoutAShortcutIsLeftAlone() {
    assertEquals("Select All", onMac("Select All"));
  }
}
