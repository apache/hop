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

package org.apache.hop.ui.hopgui.perspective.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.history.AuditManager;
import org.apache.hop.history.IAuditManager;
import org.apache.hop.history.local.LocalAuditManager;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.hopgui.file.GraphCanvasTestBase;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.shared.FileChangeGuard;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A tab with changes that weren't saved comes back with them when Hop GUI starts again, or when it
 * moves to another window. Saving it still asks when something else wrote its file.
 */
@Tag("uitest")
class RestoredSqlTabUiTest extends GraphCanvasTestBase {

  @TempDir Path folder;

  private final IAuditManager auditManager = AuditManager.getActive();

  @BeforeAll
  static void registerGuiPlugins() throws HopException {
    HopGuiEnvironment.init();
  }

  /** Where a workbench keeps its tabs, for the next one to open them. */
  @BeforeEach
  void startWithoutTabs() {
    AuditManager.getInstance()
        .setActiveAuditManager(new LocalAuditManager(folder.resolve("audit").toString()));
  }

  @AfterEach
  void restoreAuditManager() {
    AuditManager.getInstance().setActiveAuditManager(auditManager);
  }

  @Test
  void whatWasWrittenBeforeItCameBackIsAskedAbout() throws Exception {
    assertAsks(true);
  }

  /** Also for a tab that a Hop GUI from before this kept, which didn't tell how its file was. */
  @Test
  void whatIsWrittenAfterItCameBackIsAskedAbout() throws Exception {
    assertAsks(false);
  }

  private void assertAsks(boolean writtenBefore) throws Exception {
    Path file = Files.writeString(folder.resolve("load.sql"), "SELECT 'as it was'");
    AtomicReference<DatabaseSqlEditorTab> tab = new AtomicReference<>();
    withScene(
        shell -> {
          shell.setSize(900, 600);
          shell.setLayout(new FillLayout());
          try {
            DatabaseWorkbench workbench = new DatabaseWorkbench(shell, new Host(shell));
            Map<String, Object> kept = keptOfAChangedTab(workbench, file);
            if (writtenBefore) {
              Files.writeString(file, "SELECT 'theirs'");
            } else {
              kept.remove(DatabaseSqlTabMemory.PROP_FILE_HASH);
            }
            assertTrue(workbench.restoreSqlTab(DatabaseSqlTabMemory.Snapshot.fromStateMap(kept)));
            tab.set((DatabaseSqlEditorTab) workbench.getActiveFileTypeHandler());
            assertTrue(tab.get().hasChanged());
            Files.writeString(file, "SELECT 'theirs'");
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          display.asyncExec(
              () -> {
                try {
                  tab.get().save();
                } catch (HopException e) {
                  throw new IllegalStateException(e);
                }
              });
        },
        bot ->
            bot.shell(BaseMessages.getString(FileChangeGuard.class, "FileChangeGuard.Dialog.Title"))
                .bot()
                .button(BaseMessages.getString(MessageBox.class, "System.Button.No"))
                .click());
    assertEquals("SELECT 'theirs'", Files.readString(file));
  }

  /** What is kept of a tab when Hop GUI closes. */
  private static Map<String, Object> keptOfAChangedTab(DatabaseWorkbench workbench, Path file) {
    DatabaseMeta warehouse = Host.warehouse();
    DatabaseSqlEditorTab tab = workbench.openSqlTab(warehouse, null, file.toString(), null, false);
    tab.applyBuffer("SELECT 'mine'", true);
    Map<String, Object> kept = DatabaseSqlTabMemory.snapshotOf(tab).toStateMap();
    workbench.closeSqlEditorTabs();
    return kept;
  }

  /** What the workbench is in. */
  private record Host(Shell shell) implements IDatabaseWorkbenchHost {
    private static final IVariables VARIABLES = new Variables();

    static DatabaseMeta warehouse() {
      DatabaseMeta warehouse = new DatabaseMeta();
      warehouse.setName("warehouse");
      return warehouse;
    }

    @Override
    public HopGui getHopGui() {
      return hopGui();
    }

    @Override
    public Shell getShell() {
      return shell;
    }

    @Override
    public Display getDisplay() {
      return shell.getDisplay();
    }

    @Override
    public IVariables getVariables() {
      return VARIABLES;
    }

    @Override
    public IHopMetadataProvider getMetadataProvider() {
      try {
        MemoryMetadataProvider provider = new MemoryMetadataProvider();
        provider.getSerializer(DatabaseMeta.class).save(warehouse());
        return provider;
      } catch (HopException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public ILoggingObject getLoggingObject() {
      return new LoggingObject("test");
    }

    @Override
    public void activate() {
      // It is the only one
    }

    @Override
    public void asyncExec(Runnable runnable) {
      getDisplay().asyncExec(runnable);
    }

    @Override
    public void updateGui(IHopFileTypeHandler handler) {
      // There is no menu
    }
  }
}
