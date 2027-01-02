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

package org.apache.hop.ui.hopgui.perspective.explorer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.perspective.TabItemHandler;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;

/**
 * Renaming a file changes the files that use it, and reloads their tabs: what isn't saved there
 * would be gone.
 */
@Tag("uitest")
class RenamedFileReferencesUiTest extends SwtBotTestBase {

  private static final String SAVE_TITLE =
      BaseMessages.getString(
          MetadataPerspective.class, "MetadataPerspective.RenameMetadata.UpdateReferences.Title");
  private static final String UPDATE_TITLE =
      BaseMessages.getString(
          ExplorerPerspective.class, "ExplorerPerspective.UpdateFileReferences.Title");

  @TempDir Path home;

  /** The Hop GUI constructor is protected; a test builds one through a subclass. */
  private static class TestHopGui extends HopGui {}

  /** A transform that runs the pipeline its setting filename names, as Simple mapping does. */
  @Transform(id = "TestRunsPipeline", name = "Runs a pipeline", categoryDescription = "Test")
  public static class RunsPipelineMeta
      extends TransformWithMappingMeta<ITransform, ITransformData> {}

  @BeforeAll
  static void registerPlugins() throws Exception {
    HopGuiEnvironment.init();
    TransformPluginType.getInstance().registerClassPathPlugin(RunsPipelineMeta.class);
  }

  @Test
  void aTabWithChangesIsSavedBeforeItsFileIsUpdated() throws Exception {
    IHopFileTypeHandler tab = changedTab();
    renameLoad(
        tab,
        bot -> {
          answer(bot, SAVE_TITLE, "Yes");
          answer(bot, UPDATE_TITLE, "Yes");
        });
    InOrder order = inOrder(tab);
    order.verify(tab).save();
    order.verify(tab).reload();
    assertTrue(Files.readString(home.resolve("main.hpl")).contains("${PROJECT_HOME}/renamed.hpl"));
  }

  @Test
  void nothingIsUpdatedWhenTheSaveIsCalledOff() throws Exception {
    IHopFileTypeHandler tab = changedTab();
    String before = renameLoad(tab, bot -> answer(bot, SAVE_TITLE, "Cancel"));
    verify(tab, never()).reload();
    assertEquals(before, Files.readString(home.resolve("main.hpl")));
  }

  /** The tab of main.hpl, which runs load.hpl. Once it's saved, it has no changes left. */
  private IHopFileTypeHandler changedTab() throws Exception {
    IHopFileTypeHandler tab = mock(IHopFileTypeHandler.class);
    when(tab.getFilename()).thenReturn(home.resolve("main.hpl").toString());
    when(tab.hasChanged()).thenReturn(true);
    doAnswer(call -> when(tab.hasChanged()).thenReturn(false)).when(tab).save();
    return tab;
  }

  /**
   * Does what the Explorer does once load.hpl is called renamed.hpl.
   *
   * @return main.hpl as it was
   */
  private String renameLoad(IHopFileTypeHandler tab, Consumer<SWTBot> answers) throws Exception {
    String main =
        "<pipeline><transform><name>Load</name><type>TestRunsPipeline</type>"
            + "<filename>${PROJECT_HOME}/load.hpl</filename></transform></pipeline>";
    Files.writeString(home.resolve("main.hpl"), main);
    Files.writeString(home.resolve("renamed.hpl"), "<pipeline/>");
    withScene(
        shell -> {
          HopGui hopGui = new TestHopGui();
          hopGui.getShell().dispose();
          hopGui.setShell(shell);
          hopGui.getVariables().setVariable("PROJECT_HOME", home.toString());
          ExplorerPerspective explorer = new ExplorerPerspective();
          set(explorer, "hopGui", hopGui);
          items(explorer).add(new TabItemHandler(null, tab));
          set(new MetadataPerspective(), "hopGui", hopGui);
          display.asyncExec(
              () ->
                  explorer.updateReferencesToMovedOrRenamedFile(
                      List.of(home.resolve("load.hpl").toString()),
                      List.of(home.resolve("renamed.hpl").toString())));
        },
        bot -> {
          try {
            answers.accept(bot);
          } finally {
            closeDialogs();
          }
        });
    return main;
  }

  /** A dialog that is left open keeps the UI thread. */
  private static void closeDialogs() {
    display.asyncExec(
        () ->
            Arrays.stream(display.getShells())
                .filter(shell -> shell.getParent() != null)
                .forEach(Shell::close));
    display.wake();
  }

  private static void answer(SWTBot bot, String title, String button) {
    bot.shell(title)
        .bot()
        .button(BaseMessages.getString(MessageBox.class, "System.Button." + button))
        .click();
  }

  @SuppressWarnings("unchecked")
  private static List<TabItemHandler> items(ExplorerPerspective explorer) {
    try {
      return (List<TabItemHandler>) field(explorer, "items").get(explorer);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void set(Object target, String name, Object value) {
    try {
      field(target, name).set(target, value);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Field field(Object target, String name) throws ReflectiveOperationException {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field;
  }
}
