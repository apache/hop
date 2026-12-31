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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.servlet.http.HttpSession;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.workflow.WorkflowMeta;
import org.eclipse.rap.rwt.RWT;
import org.eclipse.rap.rwt.service.ServiceManager;
import org.eclipse.rap.rwt.service.UISession;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.FileDialog;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

class HopWebUserFilePluginTest {

  @TempDir Path tempDirectory;

  @BeforeAll
  static void initializeLogging() {
    HopLogStore.init();
  }

  @Test
  void uploadedPipelineIsUnsavedAndIndependentOfTemporaryFile() throws Exception {
    Path upload = tempDirectory.resolve("pipeline with spaces #1.hpl");
    Files.writeString(upload, "<pipeline><info><name>Uploaded pipeline</name></info></pipeline>");

    PipelineMeta model =
        (PipelineMeta)
            HopWebUserFilePlugin.readUploadedFile(
                upload.getFileName().toString(),
                upload,
                new MemoryMetadataProvider(),
                new Variables());
    Files.delete(upload);

    assertNull(model.getFilename());
    assertEquals("Uploaded pipeline", model.getName());
    assertTrue(model.hasChanged());
    assertTrue(model.getXml(new Variables()).contains("Uploaded pipeline"));
  }

  @Test
  void uploadedWorkflowIsUnsavedAndIndependentOfTemporaryFile() throws Exception {
    Path upload = tempDirectory.resolve("workflow.hwf");
    Files.writeString(upload, "<workflow><name>Uploaded workflow</name></workflow>");

    WorkflowMeta model =
        (WorkflowMeta)
            HopWebUserFilePlugin.readUploadedFile(
                "workflow.hwf", upload, new MemoryMetadataProvider(), new Variables());
    Files.delete(upload);

    assertNull(model.getFilename());
    assertEquals("Uploaded workflow", model.getName());
    assertTrue(model.hasChanged());
    assertTrue(model.getXml(new Variables()).contains("Uploaded workflow"));
  }

  @Test
  void rejectsWrongXmlTypeAndMalformedUpload() throws Exception {
    Path upload = tempDirectory.resolve("invalid.hpl");
    Files.writeString(upload, "<workflow><name>Wrong type</name></workflow>");
    assertThrows(
        HopException.class,
        () ->
            HopWebUserFilePlugin.readUploadedFile(
                "invalid.hpl", upload, new MemoryMetadataProvider(), new Variables()));

    Files.writeString(upload, "<pipeline>");
    assertThrows(
        HopException.class,
        () ->
            HopWebUserFilePlugin.readUploadedFile(
                "invalid.hpl", upload, new MemoryMetadataProvider(), new Variables()));
  }

  @Test
  void successfulDownloadClearsOnlyTheUploadedRevision() throws Exception {
    PipelineMeta model = new PipelineMeta();
    model.setName("Downloaded pipeline");
    model.setChanged();
    IHopFileTypeHandler handler = handler(model);

    HopWebUserFilePlugin.markDownloaded(handler, HopWebUserFilePlugin.serialize(handler));

    assertFalse(model.hasChanged());
    assertNull(model.getFilename());
    verify(handler).updateGui();
  }

  @Test
  void successfulWorkflowDownloadClearsItsChangedFlag() throws Exception {
    WorkflowMeta model = new WorkflowMeta();
    model.setName("Downloaded workflow");
    model.setChanged();
    IHopFileTypeHandler handler = mock(IHopFileTypeHandler.class);
    when(handler.getSubject()).thenReturn(model);
    when(handler.getVariables()).thenReturn(new Variables());

    HopWebUserFilePlugin.markDownloaded(handler, HopWebUserFilePlugin.serialize(handler));

    assertFalse(model.hasChanged());
    verify(handler).updateGui();
  }

  @Test
  void downloadDoesNotDiscardEditsMadeWhileTransferWasPending() throws Exception {
    PipelineMeta model = new PipelineMeta();
    model.setName("Before download");
    IHopFileTypeHandler handler = handler(model);
    byte[] snapshot = HopWebUserFilePlugin.serialize(handler);
    model.setName("Edited during download");
    model.setChanged();

    HopWebUserFilePlugin.markDownloaded(handler, snapshot);

    assertTrue(model.hasChanged());
    verify(handler, never()).updateGui();
  }

  @Test
  void downloadingCopyDoesNotMarkServerFileAsSaved() throws Exception {
    PipelineMeta model = new PipelineMeta();
    model.setName("Server pipeline");
    model.setChanged();
    IHopFileTypeHandler handler = handler(model);
    when(handler.getFilename()).thenReturn("project/server.hpl");

    HopWebUserFilePlugin.markDownloaded(handler, HopWebUserFilePlugin.serialize(handler));

    assertTrue(model.hasChanged());
    verify(handler, never()).updateGui();
  }

  private static IHopFileTypeHandler handler(PipelineMeta model) {
    IHopFileTypeHandler handler = mock(IHopFileTypeHandler.class);
    when(handler.getSubject()).thenReturn(model);
    when(handler.getVariables()).thenReturn(new Variables());
    return handler;
  }

  @Test
  void browserActionsAreRegisteredInsideTheFileUserMenu() throws Exception {
    assertEquals(
        HopGui.ID_MAIN_MENU,
        HopWebUserFilePlugin.class
            .getDeclaredMethod("menuFileUser")
            .getAnnotation(GuiMenuElement.class)
            .parentId());
    assertUserFileMenuAction("newFile", "15010-menu-file-user-new");
    assertUserFileMenuAction("openFile", "15020-menu-file-user-open");
    assertUserFileMenuAction("saveFile", HopGui.ID_MAIN_MENU_FILE_USER_SAVE);
    assertUserFileMenuAction("saveFileAs", HopGui.ID_MAIN_MENU_FILE_USER_SAVE_AS);
    assertUserFileMenuAction("exportToSvg", HopGui.ID_MAIN_MENU_FILE_USER_EXPORT_TO_SVG);
    assertUserFileMenuAction("exportProjectZip", HopGui.ID_MAIN_MENU_FILE_USER_EXPORT_PROJECT);
    assertUserFileMenuAction("importFromKettleZip", HopGui.ID_MAIN_MENU_FILE_USER_IMPORT_KETTLE);
    assertEquals(
        "ui/images/kettle-logo.svg",
        HopWebUserFilePlugin.class
            .getDeclaredMethod("importFromKettleZip")
            .getAnnotation(GuiMenuElement.class)
            .image());
  }

  @Test
  void extractsSingleProjectFolder() throws Exception {
    Path zip = zip("my-project/example.ktr", "kettle");
    Path extractionDirectory = Files.createDirectory(tempDirectory.resolve("extract-project"));

    Path source = HopWebUserFilePlugin.extractZip(zip, extractionDirectory);

    assertEquals(extractionDirectory.resolve("my-project"), source);
    assertEquals("kettle", Files.readString(source.resolve("example.ktr"), StandardCharsets.UTF_8));
  }

  @Test
  void rejectsPathsOutsideExtractionDirectory() throws Exception {
    Path zip = zip("../outside.ktr", "unsafe");
    Path extractionDirectory = Files.createDirectory(tempDirectory.resolve("extract-traversal"));

    HopException exception =
        assertThrows(
            HopException.class, () -> HopWebUserFilePlugin.extractZip(zip, extractionDirectory));
    assertFalse(Files.exists(tempDirectory.resolve("outside.ktr")));
    assertFalse(exception.getMessage().contains("outside.ktr"));
  }

  @Test
  void rejectsWindowsStylePathTraversal() throws Exception {
    Path zip = zip("..\\outside.ktr", "unsafe");
    Path extractionDirectory = Files.createDirectory(tempDirectory.resolve("extract-windows"));

    assertThrows(
        HopException.class, () -> HopWebUserFilePlugin.extractZip(zip, extractionDirectory));
    assertFalse(Files.exists(tempDirectory.resolve("outside.ktr")));
  }

  @Test
  void rejectsAbsoluteAndDriveQualifiedPaths() throws Exception {
    Path unixZip = zip("/outside.ktr", "unsafe");
    Path driveZip = zip("C:/outside.ktr", "unsafe");
    Path unixDirectory = Files.createDirectory(tempDirectory.resolve("extract-absolute"));
    Path driveDirectory = Files.createDirectory(tempDirectory.resolve("extract-drive"));

    assertThrows(HopException.class, () -> HopWebUserFilePlugin.extractZip(unixZip, unixDirectory));
    assertThrows(
        HopException.class, () -> HopWebUserFilePlugin.extractZip(driveZip, driveDirectory));
  }

  @Test
  void rejectsHighlyCompressedZipBomb() throws Exception {
    Path zip = zip("project/repeated.ktr", "0".repeat(2 * 1024 * 1024));
    Path extractionDirectory = Files.createDirectory(tempDirectory.resolve("extract-ratio"));

    assertThrows(
        HopException.class, () -> HopWebUserFilePlugin.extractZip(zip, extractionDirectory));
  }

  @Test
  void sanitizesDownloadHeaders() {
    String filename = UserFileTransfer.safeHeaderFilename("report\r\n\".svg");

    assertFalse(filename.contains("\r"));
    assertFalse(filename.contains("\n"));
    assertFalse(filename.contains("\""));
    assertTrue(UserFileTransfer.contentDisposition(filename).startsWith("attachment;"));
  }

  @Test
  void openFileOpensMultipleUploadedPipelinesAndWorkflowsInSeparateTabs() throws Exception {
    Path sessionDir = Files.createDirectory(tempDirectory.resolve("session-multi"));
    ExplorerPerspective explorer = mock(ExplorerPerspective.class);
    IHopFileTypeHandler pipelineHandler = mock(IHopFileTypeHandler.class);
    IHopFileTypeHandler workflowHandler = mock(IHopFileTypeHandler.class);
    when(explorer.addPipeline(any(PipelineMeta.class))).thenReturn(pipelineHandler);
    when(explorer.addWorkflow(any(WorkflowMeta.class))).thenReturn(workflowHandler);

    List<Integer> dialogStyles = new ArrayList<>();
    List<Path> uploadDirectories = new ArrayList<>();
    try (MockedStatic<RWT> rwt = mockRwtSession(sessionDir);
        MockedStatic<HopGui> hopGuiStatic = mockHopGui(explorer);
        MockedConstruction<FileDialog> dialogs =
            mockConstruction(
                FileDialog.class,
                (dialog, context) -> {
                  dialogStyles.add((Integer) context.arguments().get(1));
                  doAnswer(
                          invocation -> {
                            uploadDirectories.add(
                                ((java.io.File) invocation.getArgument(0)).toPath());
                            return null;
                          })
                      .when(dialog)
                      .setUploadDirectory(any(java.io.File.class));
                  when(dialog.open())
                      .thenAnswer(
                          invocation -> {
                            Path dir = uploadDirectories.getFirst();
                            Path pipeline =
                                Files.writeString(
                                    dir.resolve("first.hpl"),
                                    "<pipeline><info><name>First pipeline</name></info></pipeline>");
                            Path workflow =
                                Files.writeString(
                                    dir.resolve("second.hwf"),
                                    "<workflow><name>Second workflow</name></workflow>");
                            when(dialog.getFileNames())
                                .thenReturn(
                                    new String[] {pipeline.toString(), workflow.toString()});
                            return pipeline.toString();
                          });
                })) {
      new HopWebUserFilePlugin().openFile();

      assertEquals(List.of(SWT.OPEN | SWT.MULTI), dialogStyles);
      ArgumentCaptor<PipelineMeta> pipelineCaptor = ArgumentCaptor.forClass(PipelineMeta.class);
      ArgumentCaptor<WorkflowMeta> workflowCaptor = ArgumentCaptor.forClass(WorkflowMeta.class);
      verify(explorer).addPipeline(pipelineCaptor.capture());
      verify(explorer).addWorkflow(workflowCaptor.capture());
      assertEquals("First pipeline", pipelineCaptor.getValue().getName());
      assertNull(pipelineCaptor.getValue().getFilename());
      assertTrue(pipelineCaptor.getValue().hasChanged());
      assertEquals("Second workflow", workflowCaptor.getValue().getName());
      assertNull(workflowCaptor.getValue().getFilename());
      assertTrue(workflowCaptor.getValue().hasChanged());
      verify(pipelineHandler).updateGui();
      verify(workflowHandler).updateGui();
      verify(explorer, times(2)).activate();
      assertFalse(Files.exists(uploadDirectories.getFirst()));
    }
  }

  @Test
  void openFileNamesBrokenFileInErrorAndStillOpensRemainingFiles() throws Exception {
    Path sessionDir = Files.createDirectory(tempDirectory.resolve("session-broken"));
    ExplorerPerspective explorer = mock(ExplorerPerspective.class);
    IHopFileTypeHandler pipelineHandler = mock(IHopFileTypeHandler.class);
    when(explorer.addPipeline(any(PipelineMeta.class))).thenReturn(pipelineHandler);

    List<Path> uploadDirectories = new ArrayList<>();
    List<List<?>> errorDialogArguments = new ArrayList<>();
    try (MockedStatic<RWT> rwt = mockRwtSession(sessionDir);
        MockedStatic<HopGui> hopGuiStatic = mockHopGui(explorer);
        MockedConstruction<ErrorDialog> errorDialogs =
            mockConstruction(
                ErrorDialog.class,
                (dialog, context) -> errorDialogArguments.add(context.arguments()));
        MockedConstruction<FileDialog> dialogs =
            mockConstruction(
                FileDialog.class,
                (dialog, context) -> {
                  doAnswer(
                          invocation -> {
                            uploadDirectories.add(
                                ((java.io.File) invocation.getArgument(0)).toPath());
                            return null;
                          })
                      .when(dialog)
                      .setUploadDirectory(any(java.io.File.class));
                  when(dialog.open())
                      .thenAnswer(
                          invocation -> {
                            Path dir = uploadDirectories.getFirst();
                            Path broken =
                                Files.writeString(dir.resolve("broken.hpl"), "<pipeline>");
                            Path good =
                                Files.writeString(
                                    dir.resolve("good.hpl"),
                                    "<pipeline><info><name>Good pipeline</name></info></pipeline>");
                            when(dialog.getFileNames())
                                .thenReturn(new String[] {broken.toString(), good.toString()});
                            return broken.toString();
                          });
                })) {
      new HopWebUserFilePlugin().openFile();

      assertEquals(1, errorDialogs.constructed().size());
      List<?> args = errorDialogArguments.getFirst();
      String title = (String) args.get(1);
      String message = (String) args.get(2);
      Exception displayedFailure = (Exception) args.get(3);
      assertEquals(
          BaseMessages.getString(HopWebUserFilePlugin.class, "HopGui.FileBrowser.Error.Title"),
          title);
      assertEquals(
          BaseMessages.getString(
              HopWebUserFilePlugin.class, "HopGui.FileBrowser.Error.Open", "broken.hpl"),
          message);
      assertTrue(message.contains("broken.hpl"));
      assertFalse(message.contains(uploadDirectories.getFirst().toString()));
      assertTrue(displayedFailure.getMessage().contains("broken.hpl"));
      assertNull(displayedFailure.getCause());

      ArgumentCaptor<PipelineMeta> pipelineCaptor = ArgumentCaptor.forClass(PipelineMeta.class);
      verify(explorer, times(1)).addPipeline(pipelineCaptor.capture());
      assertEquals("Good pipeline", pipelineCaptor.getValue().getName());
      verify(pipelineHandler).updateGui();
      verify(explorer, times(1)).activate();
      assertFalse(Files.exists(uploadDirectories.getFirst()));
    }
  }

  @Test
  void openFileWarnsWhenFilesShareTheSameName() throws Exception {
    Path sessionDir = Files.createDirectory(tempDirectory.resolve("session-duplicate"));
    ExplorerPerspective explorer = mock(ExplorerPerspective.class);
    IHopFileTypeHandler pipelineHandler = mock(IHopFileTypeHandler.class);
    when(explorer.addPipeline(any(PipelineMeta.class))).thenReturn(pipelineHandler);

    List<Path> uploadDirectories = new ArrayList<>();
    List<Integer> messageBoxStyles = new ArrayList<>();
    try (MockedStatic<RWT> rwt = mockRwtSession(sessionDir);
        MockedStatic<HopGui> hopGuiStatic = mockHopGui(explorer);
        MockedConstruction<ErrorDialog> errorDialogs = mockConstruction(ErrorDialog.class);
        MockedConstruction<MessageBox> messageBoxes =
            mockConstruction(
                MessageBox.class,
                (box, context) -> messageBoxStyles.add((Integer) context.arguments().get(1)));
        MockedConstruction<FileDialog> dialogs =
            mockConstruction(
                FileDialog.class,
                (dialog, context) -> {
                  doAnswer(
                          invocation -> {
                            uploadDirectories.add(
                                ((java.io.File) invocation.getArgument(0)).toPath());
                            return null;
                          })
                      .when(dialog)
                      .setUploadDirectory(any(java.io.File.class));
                  when(dialog.open())
                      .thenAnswer(
                          invocation -> {
                            Path dir = uploadDirectories.getFirst();
                            Path duplicate =
                                Files.writeString(
                                    dir.resolve("load.hpl"),
                                    "<pipeline><info><name>Stock load</name></info></pipeline>");
                            Path other =
                                Files.writeString(
                                    dir.resolve("other.hpl"),
                                    "<pipeline><info><name>Other pipeline</name></info></pipeline>");
                            when(dialog.getFileNames())
                                .thenReturn(
                                    new String[] {
                                      duplicate.toString(), other.toString(), duplicate.toString()
                                    });
                            return duplicate.toString();
                          });
                })) {
      new HopWebUserFilePlugin().openFile();

      verify(explorer, times(2)).addPipeline(any(PipelineMeta.class));
      assertEquals(0, errorDialogs.constructed().size());
      assertEquals(1, messageBoxes.constructed().size());
      assertEquals(List.of(SWT.OK | SWT.ICON_WARNING), messageBoxStyles);
      MessageBox box = messageBoxes.constructed().getFirst();
      verify(box)
          .setText(
              BaseMessages.getString(HopWebUserFilePlugin.class, "HopGui.FileBrowser.Error.Title"));
      ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
      verify(box).setMessage(messageCaptor.capture());
      assertEquals(
          BaseMessages.getString(
              HopWebUserFilePlugin.class, "HopGui.FileBrowser.Warning.DuplicateNames", "load.hpl"),
          messageCaptor.getValue());
      assertTrue(messageCaptor.getValue().contains("load.hpl"));
      assertFalse(messageCaptor.getValue().contains("other.hpl"));
      verify(box).open();
      assertFalse(Files.exists(uploadDirectories.getFirst()));
    }
  }

  private static MockedStatic<RWT> mockRwtSession(Path sessionDir) {
    ServiceManager serviceManager = mock(ServiceManager.class);
    UISession uiSession = mock(UISession.class);
    HttpSession httpSession = mock(HttpSession.class);
    when(uiSession.getId()).thenReturn("test-ui-session");
    when(uiSession.getHttpSession()).thenReturn(httpSession);
    when(httpSession.getId()).thenReturn("test-http-session");
    when(uiSession.getAttribute(HopWebUserFilePlugin.class.getName() + ".tempDirectory"))
        .thenReturn(sessionDir);
    MockedStatic<RWT> rwt = mockStatic(RWT.class);
    rwt.when(RWT::getServiceManager).thenReturn(serviceManager);
    rwt.when(RWT::getUISession).thenReturn(uiSession);
    return rwt;
  }

  private static MockedStatic<HopGui> mockHopGui(ExplorerPerspective explorer) {
    HopGui hopGui = mock(HopGui.class);
    Shell shell = mock(Shell.class);
    Display display = mock(Display.class);
    when(shell.getDisplay()).thenReturn(display);
    when(hopGui.getShell()).thenReturn(shell);
    when(hopGui.getActiveShell()).thenReturn(shell);
    Variables variables = new Variables();
    when(hopGui.getMetadataProvider())
        .thenReturn(new MultiMetadataProvider(variables, new MemoryMetadataProvider()));
    when(hopGui.getVariables()).thenReturn(variables);
    when(hopGui.getLog()).thenReturn(mock(ILogChannel.class));
    MockedStatic<HopGui> hopGuiStatic = mockStatic(HopGui.class);
    hopGuiStatic.when(HopGui::getInstance).thenReturn(hopGui);
    hopGuiStatic.when(HopGui::getExplorerPerspective).thenReturn(explorer);
    return hopGuiStatic;
  }

  private Path zip(String name, String content) throws Exception {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (ZipOutputStream zip = new ZipOutputStream(output)) {
      zip.putNextEntry(new ZipEntry(name));
      zip.write(content.getBytes(StandardCharsets.UTF_8));
      zip.closeEntry();
    }
    Path zipFile = tempDirectory.resolve(UUID.randomUUID() + ".zip");
    Files.write(zipFile, output.toByteArray());
    return zipFile;
  }

  private static void assertUserFileMenuAction(String methodName, String id) throws Exception {
    Method method = HopWebUserFilePlugin.class.getDeclaredMethod(methodName);
    GuiMenuElement menu = method.getAnnotation(GuiMenuElement.class);
    assertNotNull(menu);
    assertEquals(id, menu.id());
    assertEquals(HopWebUserFilePlugin.ID_MAIN_MENU_FILE_USER, menu.parentId());
  }
}
