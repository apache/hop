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

package org.apache.hop.execution.remote;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionData;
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
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.www.GetExecutionInfoServlet;
import org.apache.hop.www.RegisterExecutionInfoServlet;
import org.apache.hop.www.RemoteHopServer;

@GuiPlugin(description = "File execution information location GUI elements")
@ExecutionInfoLocationPlugin(
    id = "remote-location",
    name = "Remote location",
    description = "Stores execution information on a remote Hop server")
@Getter
@Setter
public class RemoteExecutionInfoLocation implements IExecutionInfoLocation {

  @HopMetadataProperty protected String pluginId;

  @HopMetadataProperty protected String pluginName;

  @GuiWidgetElement(
      id = "hopServer",
      order = "010",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.METADATA,
      metadata = HopServerMeta.class,
      toolTip = "i18n::RemoteExecutionInfoLocation.HopServer.Tooltip",
      label = "i18n::RemoteExecutionInfoLocation.HopServer.Label")
  @HopMetadataProperty(
      key = "server",
      hopMetadataPropertyType = HopMetadataPropertyType.SERVER_DEFINITION)
  protected String serverName;

  @GuiWidgetElement(
      id = "location",
      order = "020",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      toolTip = "i18n::RemoteExecutionInfoLocation.LocationName.Tooltip",
      label = "i18n::RemoteExecutionInfoLocation.LocationName.Label")
  @HopMetadataProperty(key = "location")
  protected String locationName;

  private RemoteHopServer server;
  private String actualLocationName;
  private IVariables variables;

  public RemoteExecutionInfoLocation() {}

  @SuppressWarnings("CopyConstructorMissesField")
  public RemoteExecutionInfoLocation(RemoteExecutionInfoLocation location) {
    this.pluginId = location.pluginId;
    this.pluginName = location.pluginName;
    this.serverName = location.serverName;
    this.locationName = location.locationName;
    // Set by initialize()
    this.server = null;
    this.actualLocationName = null;
    this.variables = null;
  }

  @Override
  public RemoteExecutionInfoLocation clone() {
    return new RemoteExecutionInfoLocation(this);
  }

  @Override
  public void initialize(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    this.variables = variables;
    try {
      if (StringUtils.isNotEmpty(serverName)) {
        HopServerMeta serverMeta =
            metadataProvider.getSerializer(HopServerMeta.class).load(variables.resolve(serverName));
        server = new RemoteHopServer(serverMeta);
      }

      this.actualLocationName = variables.resolve(locationName);

      validateSettings();
    } catch (Exception e) {
      throw new HopException("Error initializing remote execution information location", e);
    }
  }

  @Override
  public void close() throws HopException {
    // Nothing to close: every call builds its own HTTP client
  }

  @Override
  public void clearCaches() {
    // Nothing to cache. We think the Hop server services are not the slowest part.
  }

  @Override
  public void unBuffer(String executionId) throws HopException {
    // Nothing is buffered locally
  }

  private String getJson(Object object) throws JsonProcessingException {
    return HopJson.newMapper().writeValueAsString(object);
  }

  private void validateSettings() throws HopException {
    if (server == null) {
      throw new HopException("Please specify a Hop server to send execution information to.");
    }
    if (actualLocationName == null) {
      throw new HopException(
          "Please specify an execution information location (on the Hop server) to send execution information to.");
    }
  }

  @Override
  public void registerExecution(Execution execution) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(RegisterExecutionInfoServlet.CONTEXT_PATH + "/")
              .addParameter(
                  RegisterExecutionInfoServlet.PARAMETER_TYPE,
                  RegisterExecutionInfoServlet.TYPE_EXECUTION)
              .addParameter(RegisterExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .build();

      server.sendJson(variables, getJson(execution), uri.toString());
    } catch (Exception e) {
      throw new HopException("Error registering execution at remote location", e);
    }
  }

  @Override
  public boolean deleteExecution(String executionId) throws HopException {
    try {
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.DELETE.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, executionId)
              .build();

      validateSettings();

      String json = server.execService(variables, uri.toString());
      return Const.toBoolean(json);
    } catch (Exception e) {
      throw new HopException("Error deleting execution at remote location", e);
    }
  }

  @Override
  public void updateExecutionState(ExecutionState executionState) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(RegisterExecutionInfoServlet.CONTEXT_PATH + "/")
              .addParameter(
                  RegisterExecutionInfoServlet.PARAMETER_TYPE,
                  RegisterExecutionInfoServlet.TYPE_STATE)
              .addParameter(RegisterExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .build();

      server.sendJson(variables, getJson(executionState), uri.toString());
    } catch (Exception e) {
      throw new HopException("Error registering execution state at remote location", e);
    }
  }

  @Override
  public void registerData(ExecutionData data) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(RegisterExecutionInfoServlet.CONTEXT_PATH + "/")
              .addParameter(
                  RegisterExecutionInfoServlet.PARAMETER_TYPE,
                  RegisterExecutionInfoServlet.TYPE_DATA)
              .addParameter(RegisterExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .build();

      server.sendJson(variables, getJson(data), uri.toString());
    } catch (Exception e) {
      throw new HopException("Error registering execution data at remote location", e);
    }
  }

  @Override
  public List<String> getExecutionIds(boolean includeChildren, int limit) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE, GetExecutionInfoServlet.Type.IDS.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_CHILDREN, includeChildren ? "Y" : "N")
              .addParameter(GetExecutionInfoServlet.PARAMETER_LIMIT, Integer.toString(limit))
              .build();

      String json = server.execService(variables, uri.toString());
      String[] ids = HopJson.newMapper().readValue(json, String[].class);
      return Arrays.asList(ids);
    } catch (Exception e) {
      throw new HopException("Error get execution IDs from remote location", e);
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
    IExecutionSelector active = selector == null ? IExecutionSelector.ALL : selector;
    try {
      ExecutionListing listing = requestListing(active, active.limit());
      if (listing.more() && listing.executions().size() < active.limit()) {
        // Not every filter is one the server has: look further back
        listing = requestListing(active, active.limit() * DefaultExecutionSelector.SCAN_FACTOR);
      }
      return listing;
    } catch (HopException e) {
      // The server answers with an error: one from before 2.21 only gives the executions one by one
      return DefaultExecutionSelector.listNewestExecutions(this, active);
    } catch (Exception e) {
      throw new HopException("Error listing executions from remote location", e);
    }
  }

  /**
   * Ask the server for its newest executions, and keep the selected ones.
   *
   * @param limit how many of them the server gives, which can be more than the selector allows
   */
  private ExecutionListing requestListing(IExecutionSelector selector, int limit) throws Exception {
    validateSettings();
    URIBuilder uri =
        new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
            .addParameter(
                GetExecutionInfoServlet.PARAMETER_TYPE, GetExecutionInfoServlet.Type.LIST.name())
            .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
            .addParameter(GetExecutionInfoServlet.PARAMETER_LIMIT, Integer.toString(limit));
    addFlag(uri, GetExecutionInfoServlet.PARAMETER_CHILDREN, !selector.isSelectingParents());
    addFlag(uri, GetExecutionInfoServlet.PARAMETER_FAILED, selector.isSelectingFailed());
    addFlag(uri, GetExecutionInfoServlet.PARAMETER_RUNNING, selector.isSelectingRunning());
    addFlag(uri, GetExecutionInfoServlet.PARAMETER_FINISHED, selector.isSelectingFinished());
    if (selector.isSelectingPipelines()) {
      uri.addParameter(GetExecutionInfoServlet.PARAMETER_EXEC_TYPE, ExecutionType.Pipeline.name());
    } else if (selector.isSelectingWorkflows()) {
      uri.addParameter(GetExecutionInfoServlet.PARAMETER_EXEC_TYPE, ExecutionType.Workflow.name());
    }
    // The server can show a date in another time zone
    String text = selector.filterText();
    if (StringUtils.isNotEmpty(text) && !DefaultExecutionSelector.canMatchStartDate(text)) {
      uri.addParameter(GetExecutionInfoServlet.PARAMETER_TEXT, text);
    }
    if (selector.startDateFilter() != null) {
      uri.addParameter(GetExecutionInfoServlet.PARAMETER_PERIOD, selector.startDateFilter().name());
    }

    String json = server.execService(variables, uri.build().toString());
    ExecutionListing listing = HopJson.newMapper().readValue(json, ExecutionListing.class);
    List<ListedExecution> selected =
        listing.executions().stream()
            .filter(
                listed ->
                    selector.isSelected(listed.execution()) && selector.isSelected(listed.state()))
            .toList();
    boolean tooMany = selected.size() > selector.limit();
    return new ExecutionListing(
        tooMany ? selected.subList(0, selector.limit()) : selected, tooMany || listing.more());
  }

  private static void addFlag(URIBuilder uri, String parameter, boolean value) {
    if (value) {
      uri.addParameter(parameter, "Y");
    }
  }

  @Override
  public Execution getExecution(String executionId) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.EXECUTION.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, executionId)
              .build();

      String json = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(json, Execution.class);
    } catch (Exception e) {
      throw new HopException("Error getting execution from remote location", e);
    }
  }

  @Override
  public ExecutionState getExecutionState(String executionId, boolean includeLogging)
      throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE, GetExecutionInfoServlet.Type.STATE.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, executionId)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_INCLUDE_LARGE_LOGGING,
                  includeLogging ? "Y" : "N")
              .build();

      String json = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(json, ExecutionState.class);
    } catch (Exception e) {
      throw new HopException("Error getting execution state from remote location", e);
    }
  }

  @Override
  public String getExecutionStateLoggingText(String executionId, int sizeLimit)
      throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.STATE_LOGGING.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, executionId)
              .addParameter(GetExecutionInfoServlet.PARAMETER_LIMIT, Integer.toString(sizeLimit))
              .build();

      String loggingText = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(loggingText, String.class);
    } catch (Exception e) {
      throw new HopException("Error reading state logging text for execution ID " + executionId, e);
    }
  }

  @Override
  public ExecutionState getExecutionState(String executionId) throws HopException {
    return getExecutionState(executionId, true);
  }

  @Override
  public List<Execution> findExecutions(String parentExecutionId) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.CHILDREN.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, parentExecutionId)
              .build();

      String json = server.execService(variables, uri.toString());
      Execution[] executions = HopJson.newMapper().readValue(json, Execution[].class);
      return Arrays.asList(executions);
    } catch (Exception e) {
      throw new HopException("Error getting execution state from remote location", e);
    }
  }

  @Override
  public List<Execution> findExecutions(IExecutionMatcher matcher) throws HopException {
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
  public Execution findPreviousSuccessfulExecution(ExecutionType executionType, String name)
      throws HopException {
    try {
      List<Execution> executions =
          findExecutions(e -> e.getExecutionType() == executionType && name.equals(e.getName()));
      for (Execution execution : executions) {
        ExecutionState executionState = getExecutionState(execution.getId());
        if (executionState != null && !executionState.isFailed()) {
          return execution;
        }
      }
      return null;
    } catch (Exception e) {
      throw new HopException("Error finding previous successful execution", e);
    }
  }

  @Override
  public ExecutionData getExecutionData(String parentExecutionId, String executionId)
      throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE, GetExecutionInfoServlet.Type.DATA.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_PARENT_ID, parentExecutionId)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, executionId)
              .build();

      String json = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(json, ExecutionData.class);
    } catch (Exception e) {
      throw new HopException("Error getting execution data from remote location", e);
    }
  }

  @Override
  public Execution findLastExecution(ExecutionType executionType, String name) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.LAST_EXECUTION.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_EXEC_TYPE, executionType.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_NAME, name)
              .build();

      String json = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(json, Execution.class);
    } catch (Exception e) {
      throw new HopException("Error finding last execution from remote location", e);
    }
  }

  @Override
  public List<String> findChildIds(ExecutionType parentExecutionType, String parentExecutionId)
      throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.CHILD_IDS.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_EXEC_TYPE, parentExecutionType.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, parentExecutionId)
              .build();

      String json = server.execService(variables, uri.toString());
      String[] ids = HopJson.newMapper().readValue(json, String[].class);
      return Arrays.asList(ids);
    } catch (Exception e) {
      throw new HopException("Error finding execution child IDs from remote location", e);
    }
  }

  @Override
  public String findParentId(String childId) throws HopException {
    try {
      validateSettings();
      URI uri =
          new URIBuilder(GetExecutionInfoServlet.CONTEXT_PATH)
              .addParameter(
                  GetExecutionInfoServlet.PARAMETER_TYPE,
                  GetExecutionInfoServlet.Type.PARENT_ID.name())
              .addParameter(GetExecutionInfoServlet.PARAMETER_LOCATION, actualLocationName)
              .addParameter(GetExecutionInfoServlet.PARAMETER_ID, childId)
              .build();

      String json = server.execService(variables, uri.toString());
      return HopJson.newMapper().readValue(json, String.class);
    } catch (Exception e) {
      throw new HopException("Error finding parent execution ID from remote location", e);
    }
  }
}
