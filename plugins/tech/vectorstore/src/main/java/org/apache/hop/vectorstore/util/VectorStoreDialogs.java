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

package org.apache.hop.vectorstore.util;

import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.TableView;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;

/** What the dialogs of the vector store transforms share. */
public final class VectorStoreDialogs {
  private static final Class<?> PKG = VectorStoreDialogs.class;

  private VectorStoreDialogs() {}

  public static String yes() {
    return BaseMessages.getString(PKG, "System.Combo.Yes");
  }

  public static String no() {
    return BaseMessages.getString(PKG, "System.Combo.No");
  }

  public static String yesNo(boolean value) {
    return value ? yes() : no();
  }

  public static boolean isYes(String text) {
    return yes().equalsIgnoreCase(text);
  }

  /** A table filling the composite of an extra group. */
  public static TableView createTable(
      IVariables variables,
      Composite parent,
      ColumnInfo[] columns,
      int rows,
      Runnable changed,
      PropsUi props) {
    TableView table =
        new TableView(
            variables,
            parent,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI,
            columns,
            rows,
            e -> changed.run(),
            props);
    FormData fdTable = new FormData();
    fdTable.left = new FormAttachment(0, 0);
    fdTable.right = new FormAttachment(100, 0);
    fdTable.top = new FormAttachment(0, 0);
    fdTable.bottom = new FormAttachment(100, 0);
    table.setLayoutData(fdTable);
    return table;
  }

  /**
   * Fills a combo widget with the names of the stream fields. They can't come from {@code
   * comboValuesMethod}, which only gets a log channel and the metadata.
   */
  public static void setComboItems(GuiCompositeWidgets widgets, String widgetId, String[] names) {
    Control control = widgets.getWidgetsMap().get(widgetId);
    if (control == null || control.isDisposed()) {
      return;
    }
    if (control instanceof ComboVar comboVar) {
      String selected = comboVar.getText();
      comboVar.setItems(names);
      if (!Utils.isEmpty(selected)) {
        comboVar.setText(selected);
      }
    } else if (control instanceof Combo combo) {
      String selected = combo.getText();
      combo.setItems(names);
      if (!Utils.isEmpty(selected)) {
        combo.setText(selected);
      }
    }
  }
}
