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

package org.apache.hop.projects.environment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotShell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The environment dialog opens at a readable width, with the configuration files second. */
@Tag("uitest")
class LifecycleEnvironmentDialogUiTest extends SwtBotTestBase {

  private static final Class<?> PKG = LifecycleEnvironmentDialog.class;

  @BeforeAll
  static void init() throws Exception {
    HopGuiEnvironment.init();
  }

  @Test
  void opensAtAReadableWidthWithConfigurationFilesSecond() {
    LifecycleEnvironment environment = new LifecycleEnvironment();
    environment.setName("dev");
    AtomicInteger width = new AtomicInteger();
    AtomicReference<String> secondTab = new AtomicReference<>();

    withDialog(
        parent -> new LifecycleEnvironmentDialog(parent, environment, new Variables()).open(),
        bot -> {
          SWTBotShell dialog =
              bot.shell(BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Shell.Name"));
          display.syncExec(
              () -> {
                Shell shell = dialog.widget;
                // The preferred width: the open shell is clipped to the screen.
                width.set(shell.computeSize(SWT.DEFAULT, SWT.DEFAULT).x);
                secondTab.set(tabFolder(shell).getItem(1).getText().trim());
              });
          dialog.close();
        });

    // Before #9165 the wrapping Regional help text made the dialog as wide as the screen.
    int maxWidth = (int) (1200 * PropsUi.getInstance().getZoomFactor());
    assertTrue(
        width.get() <= maxWidth,
        "dialog wants to be " + width.get() + " pixels wide, expected at most " + maxWidth);
    assertEquals(
        BaseMessages.getString(PKG, "LifecycleEnvironmentDialog.Tab.ConfigurationFiles"),
        secondTab.get());
  }

  private static CTabFolder tabFolder(Shell shell) {
    for (Control control : shell.getChildren()) {
      if (control instanceof CTabFolder folder) {
        return folder;
      }
    }
    throw new IllegalStateException("The environment dialog has no tab folder");
  }
}
