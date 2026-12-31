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

package org.apache.hop.ui.hopgui.perspective.metadata;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Renaming a metadata object changes the files that use it, so their tabs are saved first. */
@Tag("uitest")
class SaveBeforeRenameUiTest extends SwtBotTestBase {

  @Test
  void theRenameGoesOnOnceTheTabIsSaved() {
    assertTrue(goesOn("Yes", false));
    // Without a save, what was changed in the tab is dropped
    assertTrue(goesOn("No", true));
    assertFalse(goesOn("Cancel", true));
  }

  /** Such as when something else wrote the file, and saving the tab would undo that. */
  @Test
  void theRenameIsCalledOffWithTheSave() {
    assertFalse(goesOn("Yes", true));
  }

  /**
   * @param button the answer to whether to save the tab
   * @param changed whether the tab still has changes after that
   */
  private boolean goesOn(String button, boolean changed) {
    IHopFileTypeHandler tab = mock(IHopFileTypeHandler.class);
    when(tab.getFilename()).thenReturn("load.hpl");
    when(tab.hasChanged()).thenReturn(changed);
    AtomicBoolean goesOn = new AtomicBoolean();
    withScene(
        shell ->
            display.asyncExec(
                () -> goesOn.set(perspective(shell).promptSaveFileHandlerBeforeRefactoring(tab))),
        bot ->
            bot.shell(
                    BaseMessages.getString(
                        MetadataPerspective.class,
                        "MetadataPerspective.RenameMetadata.UpdateReferences.Title"))
                .bot()
                .button(BaseMessages.getString(MessageBox.class, "System.Button." + button))
                .click());
    return goesOn.get();
  }

  private static MetadataPerspective perspective(Shell shell) {
    return new MetadataPerspective() {
      @Override
      protected Shell getShell() {
        return shell;
      }
    };
  }
}
