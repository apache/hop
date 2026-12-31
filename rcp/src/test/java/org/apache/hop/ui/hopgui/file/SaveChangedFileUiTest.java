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

package org.apache.hop.ui.hopgui.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.base.AbstractMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.apache.hop.ui.hopgui.file.pipeline.HopPipelineFileType;
import org.apache.hop.ui.hopgui.file.shared.FileChangeGuard;
import org.apache.hop.ui.hopgui.file.workflow.HopGuiWorkflowGraph;
import org.apache.hop.ui.hopgui.file.workflow.HopWorkflowFileType;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.workflow.WorkflowMeta;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Layout;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Something else, such as a {@code git pull}, changes the file of a tab that has changes of its
 * own. Saving the tab used to undo that without a word.
 */
@Tag("uitest")
class SaveChangedFileUiTest extends GraphCanvasTestBase {

  /** The two kinds of tabs with a canvas. */
  enum Kind {
    PIPELINE(new FormLayout(), HopGui.class, "PipelineGraph.SaveFile.Dialog.Header") {
      @Override
      AbstractMeta create() {
        return new PipelineMeta();
      }

      @Override
      IHopFileTypeHandler open(Shell shell, String filename) throws HopException {
        return new HopGuiPipelineGraph(
            shell,
            hopGui(),
            new ExplorerPerspective(),
            new PipelineMeta(filename, new MemoryMetadataProvider(), new Variables()),
            new HopPipelineFileType<>());
      }
    },
    // The workflow graph gives itself GridData
    WORKFLOW(
        new GridLayout(), HopGuiWorkflowGraph.class, "HopGuiWorkflowGraph.SaveFile.Dialog.Header") {
      @Override
      AbstractMeta create() {
        return new WorkflowMeta();
      }

      @Override
      IHopFileTypeHandler open(Shell shell, String filename) throws HopException {
        return new HopGuiWorkflowGraph(
            shell,
            hopGui(),
            new ExplorerPerspective(),
            new WorkflowMeta(new Variables(), filename, new MemoryMetadataProvider()),
            new HopWorkflowFileType<>());
      }
    };

    /** The layout a tab of this kind needs around it. */
    final Layout layout;

    /** The title of the question whether to save the tab before it is closed. */
    final String closeTitle;

    Kind(Layout layout, Class<?> owner, String closeTitleKey) {
      this.layout = layout;
      this.closeTitle = BaseMessages.getString(owner, closeTitleKey);
    }

    abstract AbstractMeta create();

    abstract IHopFileTypeHandler open(Shell shell, String filename) throws HopException;
  }

  @FunctionalInterface
  private interface TabTest {
    void run(SWTBot bot, IHopFileTypeHandler tab, Path file) throws Exception;
  }

  @FunctionalInterface
  private interface Step<T> {
    T run() throws Exception;
  }

  private static final String CHANGED_TITLE =
      BaseMessages.getString(FileChangeGuard.class, "FileChangeGuard.Dialog.Title");

  @TempDir Path folder;

  @BeforeAll
  static void registerGuiPlugins() throws HopException {
    HopGuiEnvironment.init();
  }

  @ParameterizedTest
  @EnumSource
  void savingAsksBeforeItReplacesWhatSomethingElseWrote(Kind kind) {
    onTab(
        kind,
        (bot, tab, file) -> {
          write(kind, file, "theirs");

          CompletableFuture<Object> save = later(() -> save(tab));
          Shell question = bot.shell(CHANGED_TITLE).widget;
          assertEquals("No", onUi(() -> question.getDefaultButton().getText()));
          assertTrue(onUi(() -> question.getDefaultButton().isFocusControl()));
          answer(bot, CHANGED_TITLE, "No");
          save.get(10, TimeUnit.SECONDS);
          assertEquals("theirs", descriptionIn(kind, file));
          assertTrue(onUi(tab::hasChanged), "the changes in the tab are still to be saved");

          save = later(() -> save(tab));
          answer(bot, CHANGED_TITLE, "Yes");
          save.get(10, TimeUnit.SECONDS);
          assertEquals("mine", descriptionIn(kind, file));
          assertFalse(onUi(tab::hasChanged));

          // Its own file asks nothing
          later(() -> save(tab)).get(10, TimeUnit.SECONDS);
        });
  }

  @ParameterizedTest
  @EnumSource
  void aTabIsNotClosedWhenItsSaveIsCalledOff(Kind kind) {
    onTab(
        kind,
        (bot, tab, file) -> {
          write(kind, file, "theirs");
          CompletableFuture<Boolean> close = later(tab::isCloseable);
          answer(bot, kind.closeTitle, "Yes");
          answer(bot, CHANGED_TITLE, "No");
          assertFalse(close.get(10, TimeUnit.SECONDS));

          close = later(tab::isCloseable);
          answer(bot, kind.closeTitle, "Yes");
          answer(bot, CHANGED_TITLE, "Yes");
          assertTrue(close.get(10, TimeUnit.SECONDS));
          assertEquals("mine", descriptionIn(kind, file));
        });
  }

  /** Such as one with the marks of a conflict in git: the tab keeps what it has. */
  @ParameterizedTest
  @EnumSource
  void aFileThatCantBeReadStillAsks(Kind kind) {
    onTab(
        kind,
        (bot, tab, file) -> {
          String theirs = "<<<<<<< HEAD" + System.lineSeparator() + Files.readString(file);
          Files.writeString(file, theirs);
          onUi(tab::reload);

          CompletableFuture<Object> save = later(() -> save(tab));
          answer(bot, CHANGED_TITLE, "No");
          save.get(10, TimeUnit.SECONDS);
          assertEquals(theirs, Files.readString(file));
        });
  }

  /** Hop GUI already asks whether to overwrite the other file. */
  @ParameterizedTest
  @EnumSource
  void savingAsAnotherFileAsksOnce(Kind kind) {
    onTab(
        kind,
        (bot, tab, file) -> {
          Path other = file.resolveSibling("other-" + file.getFileName());
          write(kind, other, "theirs");
          CompletableFuture<Object> save =
              later(
                  () -> {
                    tab.saveAs(other.toString());
                    return tab;
                  });
          answer(bot, "Overwrite?", "Yes");
          save.get(10, TimeUnit.SECONDS);
          assertEquals("mine", descriptionIn(kind, other));
          assertEquals("as it was", descriptionIn(kind, file));
        });
  }

  /** Opens a file in a tab and changes its description there. */
  private void onTab(Kind kind, TabTest test) {
    AtomicReference<IHopFileTypeHandler> tab = new AtomicReference<>();
    Path file = folder.resolve("load" + (kind == Kind.PIPELINE ? ".hpl" : ".hwf"));
    withScene(
        shell -> {
          shell.setSize(800, 600);
          shell.setLayout(kind.layout);
          try {
            write(kind, file, "as it was");
            tab.set(kind.open(shell, file.toString()));
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          AbstractMeta meta = (AbstractMeta) tab.get().getSubject();
          meta.setDescription("mine");
          meta.setChanged();
        },
        bot -> {
          try {
            test.run(bot, tab.get(), file);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static Object save(IHopFileTypeHandler tab) throws HopException {
    tab.save();
    return tab;
  }

  /** Runs a step that can open a dialog, which keeps the UI thread until somebody answers. */
  private <T> CompletableFuture<T> later(Step<T> step) {
    CompletableFuture<T> result = new CompletableFuture<>();
    display.asyncExec(
        () -> {
          try {
            result.complete(step.run());
          } catch (Exception e) {
            result.completeExceptionally(e);
          }
        });
    return result;
  }

  private static void answer(SWTBot bot, String title, String button) {
    bot.shell(title)
        .bot()
        .button(BaseMessages.getString(MessageBox.class, "System.Button." + button))
        .click();
  }

  private static void write(Kind kind, Path file, String description) throws Exception {
    AbstractMeta meta = kind.create();
    meta.setName("load");
    meta.setDescription(description);
    Files.writeString(file, meta.getXml(new Variables()));
  }

  private static String descriptionIn(Kind kind, Path file) throws Exception {
    AbstractMeta meta =
        kind == Kind.PIPELINE
            ? new PipelineMeta(file.toString(), new MemoryMetadataProvider(), new Variables())
            : new WorkflowMeta(new Variables(), file.toString(), new MemoryMetadataProvider());
    return meta.getDescription();
  }
}
