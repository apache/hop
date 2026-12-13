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

import org.eclipse.swt.widgets.Widget;

/**
 * A parent object of {@link HopGuiKeyHandler} whose keyboard shortcuts only apply to part of the
 * window. A parent that is neither a perspective nor a control is otherwise in context everywhere:
 * its shortcuts would take the key from whatever has the focus.
 */
public interface IKeyboardShortcutScope {

  /**
   * Whether a key pressed in a widget is meant for the shortcuts of this object. A global shortcut
   * applies everywhere regardless.
   *
   * @param widget the widget the key was pressed in
   * @return true to handle the key with the shortcuts of this object
   */
  boolean isKeyboardShortcutInScope(Widget widget);
}
