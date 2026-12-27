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
 *
 */

package org.apache.hop.execution.local;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.apache.commons.vfs2.FileTypeSelector;
import org.apache.hop.core.Const;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDeleter;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionMatcher;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.ListedExecution;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;

@GuiPlugin(description = "File execution information location GUI elements")
@ExecutionInfoLocationPlugin(
    id = "local-folder",
    name = "File location",
    description = "Stores execution information in a folder structure")
public class FileExecutionInfoLocation implements IExecutionInfoLocation {

  public static final String FILENAME_EXECUTION_JSON = "execution.json";
  public static final String FILENAME_STATE_JSON = "state.json";
  public static final String FILENAME_STATE_LOG = "state.log";
  public static final String CONST_DATA_JSON = "-data.json";

  public static final int MAX_JSON_LOGGING_TEXT_SIZE = 2000;

  @HopMetadataProperty protected String pluginId;

  @HopMetadataProperty protected String pluginName;

  @GuiWidgetElement(
      id = "rootFolder",
      order = "010",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.FOLDER,
      toolTip = "i18n::LocalExecutionInfoLocation.RootFolder.Tooltip",
      label = "i18n::LocalExecutionInfoLocation.RootFolder.Label")
  @HopMetadataProperty
  protected String rootFolder;

  @GuiWidgetElement(
      id = "createParentFolder",
      order = "015",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      toolTip = "i18n::LocalExecutionInfoLocation.CreateParentFolder.Tooltip",
      label = "i18n::LocalExecutionInfoLocation.CreateParentFolder.Label")
  @HopMetadataProperty
  protected boolean createParentFolder;

  private IVariables variables;

  public FileExecutionInfoLocation() {
    this.createParentFolder = true;
  }

  public FileExecutionInfoLocation(String rootFolder) {
    this.pluginId = "local-folder";
    this.pluginName = "File location";
    this.rootFolder = rootFolder;
    this.createParentFolder = true;
  }

  public FileExecutionInfoLocation(FileExecutionInfoLocation location) {
    this.pluginId = location.pluginId;
    this.pluginName = location.pluginName;
    this.rootFolder = location.rootFolder;
    this.createParentFolder = location.createParentFolder;
    this.variables = null; // set by initialize()
  }

  public FileExecutionInfoLocation clone() {
    return new FileExecutionInfoLocation(this);
  }

  @Override
  public void initialize(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    this.variables = variables;

    if (createParentFolder && StringUtils.isNotEmpty(rootFolder)) {
      String actualRootFolder = variables.resolve(rootFolder);
      try {
        FileObject folder = HopVfs.getFileObject(actualRootFolder, variables);
        if (!folder.exists()) {
          folder.createFolder();
        }
      } catch (Exception e) {
        throw new HopException("Error creating root folder " + actualRootFolder, e);
      }
    }
  }

  @Override
  public synchronized void close() throws HopException {
    // Nothing to close
  }

  @Override
  public void clearCaches() {
    // Nothing to clear
  }

  @Override
  public void unBuffer(String executionId) throws HopException {
    // Nothing to remove from a buffer or cache
  }

  @Override
  public synchronized void registerExecution(Execution execution) throws HopException {
    try {
      // Register this execution with the
      //
      String folderName = getSubFolder(execution);

      // We can write out a single simple JSON file with execution details
      //
      String registrationFileName = folderName + Const.FILE_SEPARATOR + FILENAME_EXECUTION_JSON;

      // Create the folder(s) of the parent:
      //
      HopVfs.getFileObject(registrationFileName, variables).getParent().createFolder();

      // Write the execution information to disk...
      //
      try (OutputStream outputStream =
          HopVfs.getOutputStream(registrationFileName, false, variables)) {
        ObjectMapper mapper = HopJson.newMapper();
        mapper.writerWithDefaultPrettyPrinter().writeValue(outputStream, execution);
      }
    } catch (Exception e) {
      throw new HopException("Error registering execution information", e);
    }
  }

  @Override
  public synchronized boolean deleteExecution(String executionId) throws HopException {
    try {
      // One pass over the folder names and the id/parent fields. Loading every execution document
      // (pipeline XML and state logging) for every parent is what ran the GUI out of memory.
      deleteTree(executionId, childrenByParent(listHeaders(false)));
      return true;
    } catch (Exception e) {
      throw new HopException("Error deleting execution with ID " + executionId, e);
    }
  }

  @Override
  public synchronized int deleteExecutions(Date olderThan, IProgressMonitor monitor)
      throws HopException {
    List<Header> headers = listHeaders(olderThan != null);
    Map<String, List<String>> children = childrenByParent(headers);
    int deleted = 0;
    int failed = 0;
    HopException firstFailure = null;
    for (Header header : headers) {
      if (monitor != null && monitor.isCanceled()) {
        break;
      }
      if (StringUtils.isNotEmpty(header.parentId)) {
        continue;
      }
      if (olderThan != null && header.start != null && !header.start.before(olderThan)) {
        continue;
      }
      if (monitor != null) {
        monitor.subTask("Deleting execution " + (deleted + 1) + ": " + header.id);
      }
      try {
        deleteTree(header.id, children);
        deleted++;
      } catch (Exception e) {
        failed++;
        if (firstFailure == null) {
          firstFailure = new HopException("Error deleting execution " + header.id, e);
        }
      }
    }
    ExecutionDeleter.throwIfFailed(deleted, failed, firstFailure);
    return deleted;
  }

  private void deleteTree(String executionId, Map<String, List<String>> children)
      throws HopException {
    deleteTree(executionId, children, new HashSet<>());
  }

  private void deleteTree(String executionId, Map<String, List<String>> children, Set<String> done)
      throws HopException {
    if (StringUtils.isEmpty(executionId) || !done.add(executionId)) {
      return;
    }
    for (String childId : children.getOrDefault(executionId, List.of())) {
      deleteTree(childId, children, done);
    }
    deleteFolder(executionId);
  }

  private void deleteFolder(String executionId) throws HopException {
    FileObject executionFolder = null;
    try {
      executionFolder = HopVfs.getFileObject(getSubFolder(executionId), variables);
      if (executionFolder == null || !executionFolder.exists()) {
        return;
      }
      FileObject[] contents = executionFolder.getChildren();
      if (contents != null) {
        for (FileObject child : contents) {
          try {
            child.delete();
          } finally {
            child.close();
          }
        }
      }
      executionFolder.delete();
    } catch (Exception e) {
      throw new HopException("Error deleting execution with ID " + executionId, e);
    } finally {
      if (executionFolder != null) {
        try {
          executionFolder.close();
        } catch (Exception ignored) {
          // The folder is already deleted or was never opened.
        }
      }
    }
  }

  /** Id, parent id, and start date. The pipeline XML and the state log are not kept. */
  private static final class Header {
    private String id;
    private String parentId;
    private Date start;
  }

  private List<Header> listHeaders(boolean needStart) throws HopException {
    List<Header> headers = new ArrayList<>();
    FileObject root = null;
    try {
      root = HopVfs.getFileObject(variables.resolve(rootFolder), variables);
      if (root == null || !root.exists()) {
        return headers;
      }
      FileObject[] children = root.getChildren();
      if (children == null) {
        return headers;
      }
      for (FileObject child : children) {
        try {
          if (child == null || !child.isFolder()) {
            continue;
          }
          FileObject executionFile = child.getChild(FILENAME_EXECUTION_JSON);
          if (executionFile == null || !executionFile.exists()) {
            continue;
          }
          try (InputStream inputStream = HopVfs.getInputStream(executionFile)) {
            Header header = readHeader(inputStream, needStart);
            if (StringUtils.isEmpty(header.id)) {
              header.id = child.getName().getBaseName();
            }
            headers.add(header);
          } finally {
            executionFile.close();
          }
        } finally {
          if (child != null) {
            child.close();
          }
        }
      }
      return headers;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Error listing executions to delete", e);
    } finally {
      if (root != null) {
        try {
          root.close();
        } catch (Exception ignored) {
          // Listing already finished.
        }
      }
    }
  }

  private static Map<String, List<String>> childrenByParent(List<Header> headers) {
    Map<String, List<String>> children = new HashMap<>();
    for (Header header : headers) {
      if (StringUtils.isEmpty(header.id) || StringUtils.isEmpty(header.parentId)) {
        continue;
      }
      children.computeIfAbsent(header.parentId, key -> new ArrayList<>()).add(header.id);
    }
    return children;
  }

  /**
   * Reads identity fields and then stops. {@code executorXml} and {@code metadataJson} follow the
   * parent id and are the large parts of the file. The start date is only read when a cutoff needs
   * it, because that field is stored after the XML.
   */
  private static Header readHeader(InputStream inputStream, boolean needStart) throws IOException {
    Header header = new Header();
    boolean parentSeen = false;
    try (JsonParser parser = HopJson.newFactory().createParser(inputStream)) {
      if (parser.nextToken() != JsonToken.START_OBJECT) {
        return header;
      }
      while (parser.nextToken() != null && parser.currentToken() != JsonToken.END_OBJECT) {
        if (parser.currentToken() != JsonToken.FIELD_NAME) {
          continue;
        }
        String field = parser.currentName();
        if (!needStart && header.id != null && parentSeen && isHeavyExecutionField(field)) {
          return header;
        }
        if (parser.nextToken() == null) {
          break;
        }
        switch (field) {
          case "id" -> header.id = parser.getValueAsString();
          case "parentId" -> {
            header.parentId = parser.getValueAsString();
            parentSeen = true;
          }
          case "executionStartDate" -> header.start = readDate(parser);
          default -> parser.skipChildren();
        }
        if (needStart && header.id != null && parentSeen && "executionStartDate".equals(field)) {
          return header;
        }
      }
    }
    return header;
  }

  private static boolean isHeavyExecutionField(String field) {
    return "executorXml".equals(field) || "metadataJson".equals(field);
  }

  private static Date readDate(JsonParser parser) throws IOException {
    if (parser.currentToken() == null || parser.currentToken() == JsonToken.VALUE_NULL) {
      return null;
    }
    if (parser.currentToken().isNumeric()) {
      return new Date(parser.getLongValue());
    }
    String text = parser.getValueAsString();
    if (StringUtils.isEmpty(text)) {
      return null;
    }
    try {
      return new Date(Long.parseLong(text));
    } catch (NumberFormatException e) {
      return Date.from(Instant.parse(text));
    }
  }

  @Override
  public synchronized Execution findLastExecution(ExecutionType executionType, String name)
      throws HopException {
    try {
      List<String> ids = getExecutionIds(true, 100);
      for (String id : ids) {
        Execution execution = getExecution(id);
        if (execution.getExecutionType() == executionType && name.equals(execution.getName())) {
          return execution;
        }
      }
      return null;
    } catch (Exception e) {
      throw new HopException(
          "Error looking up the last execution of type " + executionType + " and name " + name, e);
    }
  }

  @Override
  public synchronized void updateExecutionState(ExecutionState executionState) throws HopException {
    try {
      if (executionState == null) {
        throw new HopException("Please provide a non-null ExecutionState to update");
      }

      if (executionState.getLastLogLineNr() != null) {
        // We need to add the logging text incrementally.
        // This means: read the previous value first and then add the new lines here...
        //
        ExecutionState oldState = getExecutionState(executionState.getId());
        if (oldState != null) {
          executionState.setLoggingText(
              oldState.getLoggingText() + executionState.getLoggingText());
        }
      }

      // We'll store the execution updates for transforms and actions in the same folder as the
      // corresponding pipeline or workflow.
      // It will be easier and faster to get information from smaller folders.
      //
      // Let's store the information update in a file called Pipeline-update.json
      // or Transform-update-<UUID>.json and similar for Workflows and actions
      //
      String updateFilename = getUpdateFilename(executionState);

      String loggingText = executionState.getLoggingText();
      boolean saveLoggingToFile =
          loggingText != null && loggingText.length() > MAX_JSON_LOGGING_TEXT_SIZE;
      if (saveLoggingToFile) {
        // Only save the first 10k logging text in the JSON
        //
        executionState.setLoggingText(loggingText.substring(0, MAX_JSON_LOGGING_TEXT_SIZE));
      }

      // Create the folder(s) of the parent if needed:
      //
      HopVfs.getFileObject(updateFilename, variables).getParent().createFolder();

      try (OutputStream outputStream = HopVfs.getOutputStream(updateFilename, false, variables)) {
        ObjectMapper mapper = HopJson.newMapper();
        mapper.writerWithDefaultPrettyPrinter().writeValue(outputStream, executionState);
      }

      // Also append to a log file...
      //
      if (saveLoggingToFile) {
        String logFilename = getLogFilename(executionState);
        try (OutputStream outputStream = HopVfs.getOutputStream(logFilename, false, variables)) {
          outputStream.write(loggingText.getBytes(StandardCharsets.UTF_8));
        }
      }
    } catch (Exception e) {
      throw new HopException("Error updating execution information", e);
    }
  }

  @Override
  public ExecutionState getExecutionState(String executionId) throws HopException {
    return getExecutionState(executionId, true);
  }

  @Override
  public synchronized ExecutionState getExecutionState(String executionId, boolean includeLogging)
      throws HopException {
    try {
      String updateFilename = getUpdateFilename(executionId);
      if (!HopVfs.fileExists(updateFilename, variables)) {
        return null;
      }
      try (InputStream inputStream = HopVfs.getInputStream(updateFilename, variables)) {
        ObjectMapper mapper = HopJson.newMapper();
        ExecutionState executionState = mapper.readValue(inputStream, ExecutionState.class);

        // See if we have a separate log file, for larger logging texts
        //
        if (includeLogging) {
          // Load at most 20M characters worth of logging text.
          //
          executionState.setLoggingText(getExecutionStateLoggingText(executionId, 20000000));
        }
        return executionState;
      }
    } catch (Exception e) {
      throw new HopException("Unable to get the execution status for ID " + executionId, e);
    }
  }

  @Override
  public String getExecutionStateLoggingText(String executionId, int sizeLimit)
      throws HopException {
    try {
      // Get the execution state to determine the filename.
      // We don't load the logging for performance and to avoid an infinite loop.
      //
      ExecutionState state = getExecutionState(executionId, false);
      if (state == null) {
        return null;
      }
      return getExecutionStateLoggingText(state, sizeLimit);
    } catch (Exception e) {
      throw new HopException("Error reading state logging text for execution ID " + executionId, e);
    }
  }

  protected String getExecutionStateLoggingText(ExecutionState executionState, int sizeLimit)
      throws HopException {
    try {
      // If there's a separate log file we'll read everything from there.
      String logFilename = getLogFilename(executionState);
      if (HopVfs.fileExists(logFilename, variables)) {
        // Only read the first part of the file, if a size limit was set.
        //
        try (Reader reader =
            new BufferedReader(
                new InputStreamReader(
                    HopVfs.getInputStream(logFilename, variables), StandardCharsets.UTF_8))) {
          StringBuilder log = new StringBuilder();
          int c;
          while ((c = reader.read()) != -1 && (sizeLimit <= 0 || sizeLimit > log.length())) {
            log.append((char) c);
          }
          return log.toString();
        }
      } else {
        if (StringUtils.isEmpty(executionState.getLoggingText())) {
          return null;
        }
        // Return the first part of the logging text only.
        //
        return executionState
            .getLoggingText()
            .substring(0, Math.min(sizeLimit, executionState.getLoggingText().length()));
      }
    } catch (Exception e) {
      throw new HopException(
          "Error loading the logging text associated with the execution state of "
              + executionState.getId(),
          e);
    }
  }

  /**
   * register output data for a given transform
   *
   * @param data
   * @throws HopException
   */
  public synchronized void registerData(ExecutionData data) throws HopException {
    try {
      // We simply store the data in a file with the ID of the transform in the name
      // The parent folder(s) should already exist at this time!
      //
      String dataFilename = getDataFilename(data);

      try (OutputStream outputStream = HopVfs.getOutputStream(dataFilename, false, variables)) {
        ObjectMapper mapper = HopJson.newMapper();
        mapper.writerWithDefaultPrettyPrinter().writeValue(outputStream, data);
      }
    } catch (Exception e) {
      throw new HopException("Error storing execution data", e);
    }
  }

  @Override
  public synchronized List<String> getExecutionIds(boolean includeChildren, int limit)
      throws HopException {
    try {
      // The list of IDs is simply the content of the pipelines and workflows folders
      //
      List<ExecutionIdAndDate> list = new ArrayList<>();

      List<FileObject> subFolders = new ArrayList<>();

      FileObject folder = HopVfs.getFileObject(variables.resolve(rootFolder), variables);
      if (!folder.exists()) {
        return Collections.emptyList();
      }
      FileObject[] childFolders = folder.findFiles(new FileTypeSelector(FileType.FOLDER));
      for (FileObject child : childFolders) {
        if (child.isFolder()) {
          subFolders.add(child);
        }
      }

      // There should be a file called execution.json in the folder, otherwise we ignore it
      //
      for (FileObject subFolder : subFolders) {
        FileObject executionFileObject = subFolder.getChild(FILENAME_EXECUTION_JSON);
        if (executionFileObject != null && executionFileObject.exists()) {
          ObjectMapper objectMapper = HopJson.newMapper();
          Execution execution;
          ExecutionState state = null;
          try (InputStream inputStream = HopVfs.getInputStream(executionFileObject)) {
            execution = objectMapper.readValue(inputStream, Execution.class);
          }
          try (InputStream inputStream =
              HopVfs.getInputStream(subFolder.getChild(FILENAME_STATE_JSON))) {
            state = objectMapper.readValue(inputStream, ExecutionState.class);
          } catch (Exception e) {
            // Ignore
          }
          String id = execution.getId();
          Date startDate = execution.getExecutionStartDate();
          Date updateDate = state == null ? null : state.getUpdateTime();

          if (includeChildren || StringUtils.isEmpty(execution.getParentId())) {
            list.add(new ExecutionIdAndDate(id, startDate, updateDate));
          }
        }
      }

      // Now reverse sort the list by date (latest updated first)
      //
      Collections.sort(list, ExecutionIdAndDate::compareTo);

      // Collect the IDs
      List<String> ids = new ArrayList<>();
      list.forEach(
          e -> {
            if (limit <= 0 || ids.size() < limit) {
              ids.add(e.id);
            }
          });

      return ids;
    } catch (Exception e) {
      throw new HopException("Error listing execution IDs", e);
    }
  }

  @Override
  public synchronized List<String> findChildIds(
      ExecutionType parentExecutionType, String parentExecutionId) throws HopException {
    try {
      List<String> ids = new ArrayList<>();

      // For a workflow to find its children.
      // For a Beam pipeline to find child transforms.
      //
      String suffix = CONST_DATA_JSON;
      FileObject folderObject = HopVfs.getFileObject(getSubFolder(parentExecutionId), variables);

      // In this folder we have a number of files ending with CONST_DATA_JSON
      for (FileObject child : folderObject.getChildren()) {
        if (child == null) {
          continue;
        }
        String baseName = child.getName().getBaseName();
        if (baseName.endsWith(suffix)) {
          String id = baseName.substring(0, baseName.length() - suffix.length());
          ids.add(id);
        }
      }

      return ids;
    } catch (Exception e) {
      throw new HopException(
          "Error finding children of "
              + parentExecutionType.name()
              + " execution "
              + parentExecutionId,
          e);
    }
  }

  @Override
  public synchronized Execution getExecution(String executionId) throws HopException {
    try {
      // Look in the pipeline executions
      //
      try (FileObject folder = HopVfs.getFileObject(getSubFolder(executionId), variables)) {
        if (folder == null || !folder.exists()) {
          // No Execution info to be found
          return null;
        }
        FileObject executionFileObject = folder.getChild(FILENAME_EXECUTION_JSON);
        if (!executionFileObject.exists()) {
          // No information for this ID
          return null;
        }
        ObjectMapper objectMapper = HopJson.newMapper();
        try (InputStream inputStream = HopVfs.getInputStream(executionFileObject)) {
          return objectMapper.readValue(inputStream, Execution.class);
        }
      }
    } catch (Exception e) {
      throw new HopException("Error getting execution information for ID " + executionId, e);
    }
  }

  @Override
  public synchronized List<Execution> findExecutions(String parentExecutionId) throws HopException {
    try {
      List<Execution> executions = new ArrayList<>();

      for (String id : getExecutionIds(true, 10000)) {
        Execution execution = getExecution(id);
        if (execution == null) {
          continue;
        }
        // parentId is the owning workflow or pipeline. launchedById is the action or transform
        // that started this execution. Callers pass either one.
        if (parentExecutionId.equals(execution.getParentId())
            || parentExecutionId.equals(execution.getLaunchedById())) {
          executions.add(execution);
        }
      }
      return executions;
    } catch (Exception e) {
      throw new HopException(
          "Error finding child executions for parent ID " + parentExecutionId, e);
    }
  }

  @Override
  public List<String> findExecutionIDs(IExecutionSelector pruner) throws HopException {
    return DefaultExecutionSelector.findExecutionIDs(this, pruner);
  }

  @Override
  public List<ListedExecution> listExecutions(IExecutionSelector selector) throws HopException {
    return listNewestExecutions(selector).executions();
  }

  @Override
  public ExecutionListing listNewestExecutions(IExecutionSelector selector) throws HopException {
    return DefaultExecutionSelector.listNewestExecutions(this, selector);
  }

  @Override
  public synchronized List<Execution> findExecutions(IExecutionMatcher matcher)
      throws HopException {
    try {
      List<Execution> executions = new ArrayList<>();

      for (String id : getExecutionIds(true, 0)) {
        Execution execution = getExecution(id);
        if (matcher.matches(execution)) {
          executions.add(execution);
        }
      }
      return executions;
    } catch (Exception e) {
      throw new HopException("Error finding executions with a matcher", e);
    }
  }

  @Override
  public synchronized Execution findPreviousSuccessfulExecution(
      ExecutionType executionType, String name) throws HopException {
    try {
      List<Execution> executions =
          findExecutions(e -> e.getExecutionType() == executionType && name.equals(e.getName()));
      for (Execution execution : executions) {
        ExecutionState executionState = getExecutionState(execution.getId());
        if (executionState != null && executionState.isFinishedSuccessfully()) {
          return execution;
        }
      }
      return null;
    } catch (Exception e) {
      throw new HopException("Error finding previous successful execution", e);
    }
  }

  @Override
  public synchronized String findParentId(String childId) throws HopException {
    try {
      Execution execution = getExecution(childId);
      if (execution != null && StringUtils.isNotEmpty(execution.getParentId())) {
        return execution.getParentId();
      }
      for (String id : getExecutionIds(true, 100)) {
        ExecutionState executionState = getExecutionState(id);
        if (executionState != null
            && executionState.getChildIds() != null
            && executionState.getChildIds().contains(childId)) {
          return id;
        }
      }
      return null;
    } catch (Exception e) {
      throw new HopException("Error finding parent execution for child ID " + childId, e);
    }
  }

  @Override
  public synchronized ExecutionData getExecutionData(String parentExecutionId, String executionId)
      throws HopException {
    try {
      try (FileObject folder = HopVfs.getFileObject(getSubFolder(parentExecutionId), variables)) {
        if (!folder.exists()) {
          return null;
        }

        FileObject dataFileObject = folder.getChild(executionId + CONST_DATA_JSON);
        if (dataFileObject == null || !dataFileObject.exists()) {
          return null;
        }
        try (InputStream inputStream = HopVfs.getInputStream(dataFileObject)) {
          ObjectMapper objectMapper = HopJson.newMapper();
          return objectMapper.readValue(inputStream, ExecutionData.class);
        }
      }
    } catch (Exception e) {
      throw new HopException(
          "Error looking up execution data for parent execution ID " + parentExecutionId, e);
    }
  }

  private String getSubFolder(Execution registration) {
    return variables.resolve(rootFolder) + "/" + registration.getId();
  }

  private String getSubFolder(ExecutionState update) {
    return getSubFolder(update.getId());
  }

  private String getSubFolder(String executionId) {
    return variables.resolve(rootFolder) + "/" + executionId;
  }

  private String getSubFolder(ExecutionData data) {
    return getSubFolder(data.getParentId());
  }

  private String getUpdateFilename(ExecutionState update) {
    return getUpdateFilename(update.getId());
  }

  private String getUpdateFilename(String id) {
    String filename = getSubFolder(id);
    filename += "/" + FILENAME_STATE_JSON;
    return filename;
  }

  private String getLogFilename(ExecutionState update) {
    String filename = getSubFolder(update);
    filename += "/" + update.getExecutionType().getFilePrefix() + "-" + "log.txt";
    return filename;
  }

  private String getDataFilename(ExecutionData data) {
    String filename = getSubFolder(data);
    filename += "/" + data.getOwnerId() + CONST_DATA_JSON;
    return filename;
  }

  @Override
  public String getPluginId() {
    return pluginId;
  }

  @Override
  public void setPluginId(String pluginId) {
    this.pluginId = pluginId;
  }

  @Override
  public String getPluginName() {
    return pluginName;
  }

  @Override
  public void setPluginName(String pluginName) {
    this.pluginName = pluginName;
  }

  public String getRootFolder() {
    return rootFolder;
  }

  public void setRootFolder(String rootFolder) {
    this.rootFolder = rootFolder;
  }

  public boolean isCreateParentFolder() {
    return createParentFolder;
  }

  public void setCreateParentFolder(boolean createParentFolder) {
    this.createParentFolder = createParentFolder;
  }

  private static class ExecutionIdAndDate {
    public String id;
    public Date startDate;
    public Date updateDate;

    public ExecutionIdAndDate(String id, Date startDate, Date updateDate) {
      this.id = id;
      this.startDate = startDate;
      this.updateDate = updateDate;
    }

    public int compareTo(ExecutionIdAndDate e) {
      if (e.updateDate == null || updateDate == null) {
        return e.startDate.compareTo(startDate);
      }
      return e.updateDate.compareTo(updateDate);
    }
  }
}
