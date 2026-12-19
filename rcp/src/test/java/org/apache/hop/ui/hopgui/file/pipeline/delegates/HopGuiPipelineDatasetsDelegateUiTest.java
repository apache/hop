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

package org.apache.hop.ui.hopgui.file.pipeline.delegates;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag("uitest")
class HopGuiPipelineDatasetsDelegateUiTest extends SwtBotTestBase {

  @TempDir private Path temp;

  /** A transform that declares the files it reads and writes. */
  private static final class FileTransformMeta extends BaseTransformMeta<ITransform, ITransformData>
      implements IDeclaresLineage {
    private final Supplier<List<Declaration>> declarations;

    private FileTransformMeta(Supplier<List<Declaration>> declarations) {
      this.declarations = declarations;
    }

    @Override
    public List<Declaration> declaredLineage(IVariables variables, IRowMeta inputRowMeta) {
      return declarations.get();
    }
  }

  private static TransformMeta transform(
      String name, IDeclaresLineage.Declaration... declarations) {
    return transform(name, () -> Arrays.asList(declarations));
  }

  private static TransformMeta transform(
      String name, Supplier<List<IDeclaresLineage.Declaration>> declarations) {
    return new TransformMeta("Dummy", name, new FileTransformMeta(declarations));
  }

  private static IDeclaresLineage.DeclaredFile reads(File file) {
    return new IDeclaresLineage.DeclaredFile(FileIoOperation.READ, file.getPath(), null);
  }

  private static IDeclaresLineage.DeclaredFile writes(File file) {
    return new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, file.getPath(), null);
  }

  /**
   * Builds the tab for this pipeline, shows it, waits for the datasets and gives the test its tree
   * and the graph it talks to.
   */
  private void withTab(PipelineMeta pipelineMeta, TabTest test) {
    withHiddenTab(
        pipelineMeta,
        (tabFolder, tab, graph) -> {
          Tree tree = findTree(tab.getControl());
          show(tabFolder, tab);
          awaitDatasets(tree);
          test.run(tree, graph);
        });
  }

  /** Builds the tab for this pipeline without showing it. */
  private void withHiddenTab(PipelineMeta pipelineMeta, HiddenTabTest test) {
    ensureDisplay();
    Shell shell = new Shell(display);
    shell.setLayout(new FillLayout());
    try {
      CTabFolder tabFolder = new CTabFolder(shell, SWT.NONE);
      new CTabItem(tabFolder, SWT.NONE).setText("Logging");
      tabFolder.setSelection(0);
      HopGuiPipelineGraph pipelineGraph = mock(HopGuiPipelineGraph.class);
      when(pipelineGraph.getPipelineMeta()).thenReturn(pipelineMeta);
      when(pipelineGraph.getVariables()).thenReturn(new Variables());

      CTabItem tab =
          new HopGuiPipelineDatasetsDelegate(null, pipelineGraph).addDatasetsTab(tabFolder);

      test.run(tabFolder, tab, pipelineGraph);
    } finally {
      shell.dispose();
    }
  }

  private interface TabTest {
    void run(Tree tree, HopGuiPipelineGraph pipelineGraph);
  }

  private interface HiddenTabTest {
    void run(CTabFolder tabFolder, CTabItem tab, HopGuiPipelineGraph pipelineGraph);
  }

  /** Selects the tab the way a click does: setSelection alone sends no event. */
  private static void show(CTabFolder tabFolder, CTabItem tab) {
    tabFolder.setSelection(tab);
    Event event = new Event();
    event.item = tab;
    tabFolder.notifyListeners(SWT.Selection, event);
  }

  /** Runs the event loop until the background lookup has filled the tree. */
  private static void awaitDatasets(Tree tree) {
    long deadline = System.currentTimeMillis() + 10_000;
    while (isLoading(tree)) {
      assertTrue(System.currentTimeMillis() < deadline, "the datasets never arrived");
      if (!display.readAndDispatch()) {
        sleep(10);
      }
    }
  }

  private static boolean isLoading(Tree tree) {
    return tree.getItemCount() == 1
        && tree.getItem(0).getText().equals("Looking up the tables and files of the pipeline...");
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static Tree findTree(Control control) {
    if (control instanceof Tree tree) {
      return tree;
    }
    if (control instanceof Composite composite) {
      for (Control child : composite.getChildren()) {
        Tree tree = findTree(child);
        if (tree != null) {
          return tree;
        }
      }
    }
    return null;
  }

  private static List<String> texts(TreeItem[] items) {
    return Arrays.stream(items).map(TreeItem::getText).toList();
  }

  @Test
  void listsEachFileWithTheTransformsThatReadAndWriteIt() {
    File input = temp.resolve("customers.csv").toFile();
    File output = temp.resolve("report.csv").toFile();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(transform("Read customers", reads(input)));
    pipelineMeta.addTransform(transform("Write report", writes(output)));
    pipelineMeta.addTransform(transform("Check report", reads(output)));

    withTab(
        pipelineMeta,
        (tree, graph) -> {
          TreeItem[] datasets = tree.getItems();
          assertEquals(2, datasets.length);
          assertEquals(input.getAbsolutePath(), datasets[0].getText(0));
          assertEquals("file", datasets[0].getText(1));
          assertEquals(List.of("Read by Read customers"), texts(datasets[0].getItems()));
          assertEquals(output.getAbsolutePath(), datasets[1].getText(0));
          assertEquals(
              List.of("Read by Check report", "Written by Write report"),
              texts(datasets[1].getItems()));
        });
  }

  @Test
  void aPipelineWithoutDatasetsSaysSo() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(transform("Generate rows"));

    withTab(
        pipelineMeta,
        (tree, graph) -> {
          assertEquals(1, tree.getItemCount());
          assertEquals(
              "The transforms of this pipeline declare no tables or files",
              tree.getItem(0).getText());
        });
  }

  @Test
  void doubleClickingATransformSelectsItOnTheCanvas() {
    File input = temp.resolve("customers.csv").toFile();
    TransformMeta reader = transform("Read customers", reads(input));
    TransformMeta other = transform("Generate rows");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(reader);
    pipelineMeta.addTransform(other);

    withTab(
        pipelineMeta,
        (tree, graph) -> {
          Event event = new Event();
          event.item = tree.getItem(0).getItem(0);
          tree.notifyListeners(SWT.DefaultSelection, event);

          verify(graph).unselectAll();
          assertTrue(reader.isSelected());
          assertFalse(other.isSelected());
          verify(graph).updateGui();
        });
  }

  @Test
  void aHiddenTabDoesNotLookUpTheDatasets() {
    AtomicInteger lookups = new AtomicInteger();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(
        transform(
            "Read customers",
            () -> {
              lookups.incrementAndGet();
              return List.of();
            }));

    withHiddenTab(
        pipelineMeta,
        (tabFolder, tab, graph) -> {
          assertEquals(0, lookups.get());
          assertEquals(0, findTree(tab.getControl()).getItemCount());
        });
  }

  @Test
  void theDatasetsAreLookedUpOffTheUiThread() {
    File input = temp.resolve("customers.csv").toFile();
    AtomicReference<Thread> lookupThread = new AtomicReference<>();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(
        transform(
            "Read customers",
            () -> {
              lookupThread.set(Thread.currentThread());
              return List.of(reads(input));
            }));

    withTab(
        pipelineMeta,
        (tree, graph) -> {
          assertEquals(input.getAbsolutePath(), tree.getItem(0).getText(0));
          assertNotSame(display.getThread(), lookupThread.get());
        });
  }

  @Test
  void aSlowEarlierLookupDoesNotOverwriteANewerOne() throws Exception {
    File oldFile = temp.resolve("old.csv").toFile();
    File newFile = temp.resolve("new.csv").toFile();
    CountDownLatch firstLookupStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstLookup = new CountDownLatch(1);
    AtomicInteger lookups = new AtomicInteger();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(
        transform(
            "Read file",
            () -> {
              if (lookups.incrementAndGet() == 1) {
                firstLookupStarted.countDown();
                await(releaseFirstLookup);
                return List.of(reads(oldFile));
              }
              return List.of(reads(newFile));
            }));

    withHiddenTab(
        pipelineMeta,
        (tabFolder, tab, graph) -> {
          Tree tree = findTree(tab.getControl());
          show(tabFolder, tab);
          await(firstLookupStarted);
          show(tabFolder, tab);
          awaitDatasets(tree);
          assertEquals(newFile.getAbsolutePath(), tree.getItem(0).getText(0));

          releaseFirstLookup.countDown();
          long until = System.currentTimeMillis() + 500;
          while (System.currentTimeMillis() < until) {
            if (!display.readAndDispatch()) {
              sleep(10);
            }
          }
          assertEquals(1, tree.getItemCount());
          assertEquals(newFile.getAbsolutePath(), tree.getItem(0).getText(0));
        });
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(10, TimeUnit.SECONDS), "timed out waiting for the lookup");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  @Test
  void theTabIsRegisteredForThePipelineGraph() throws Exception {
    if (GuiRegistry.getInstance().getGuiTabsMap().get(HopGuiPipelineGraph.PIPELINE_GRAPH_TABS)
        == null) {
      HopGuiEnvironment.init();
    }

    assertTrue(
        GuiRegistry.getInstance()
            .getGuiTabsMap()
            .get(HopGuiPipelineGraph.PIPELINE_GRAPH_TABS)
            .stream()
            .anyMatch(tab -> HopGuiPipelineDatasetsDelegate.TAB_ID.equals(tab.getId())));
  }
}
