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

package org.apache.hop.execution;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPluginType;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.IHopMetadataObjectFactory;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * This interface describes how execution information can be interacted with for a certain location.
 * We have methods to register and update execution information as well as methods to query this
 * information.
 */
@HopMetadataObject(objectFactory = IExecutionInfoLocation.ExecutionInfoLocationObjectFactory.class)
public interface IExecutionInfoLocation extends Cloneable {
  String getPluginId();

  void setPluginId(String pluginId);

  String getPluginName();

  void setPluginName(String pluginName);

  IExecutionInfoLocation clone();

  /**
   * Initialize a location. Load files, open database connections, ...
   *
   * @param variables
   * @param metadataProvider
   * @throws HopException
   */
  void initialize(IVariables variables, IHopMetadataProvider metadataProvider) throws HopException;

  /**
   * When you're done with this location you can call this method to clean up any left-over
   * temporary files, memory structures or database connections.
   *
   * @throws HopException in case the underlying storage had an issue
   */
  void close() throws HopException;

  /** Clear any caching to force a full refresh of execution information from source locations. */
  void clearCaches();

  /**
   * Remove any buffering or caching for the execution information with the given ID.
   *
   * @param executionId The ID of the execution information to remove from buffers or caches.
   * @throws HopException In case something goes wrong
   */
  void unBuffer(String executionId) throws HopException;

  /**
   * Register an execution of a pipeline or workflow at this location * *
   *
   * @param execution The execution information to register
   * @throws HopException In case there was a problem with the registration
   */
  void registerExecution(Execution execution) throws HopException;

  /**
   * update the execution details of an executor: pipeline, workflow, transform or action
   *
   * @param executionState The execution state to update
   * @throws HopException In case there was a problem with the update
   */
  void updateExecutionState(ExecutionState executionState) throws HopException;

  /**
   * Delete the execution with the given ID, its children and the associated information.
   *
   * @param executionId The ID of the execution to delete
   * @return true if the execution was found and deleted.
   * @throws HopException
   */
  boolean deleteExecution(String executionId) throws HopException;

  /**
   * Delete top-level executions and their children.
   *
   * @param olderThan exclusive upper bound on the execution start date. Null deletes every
   *     execution in the location. An execution with no start date is included.
   * @return how many top-level executions were deleted
   */
  default int deleteExecutions(Date olderThan) throws HopException {
    return deleteExecutions(olderThan, null);
  }

  /**
   * Same as {@link #deleteExecutions(Date)}. {@code monitor} receives a sub-task per execution and
   * can stop the loop before the next one. An execution that is already being deleted is not
   * aborted.
   *
   * @param olderThan exclusive upper bound on the execution start date. Null deletes every
   *     execution in the location.
   * @param monitor progress and cancel, or null
   * @return how many top-level executions were deleted
   */
  default int deleteExecutions(Date olderThan, IProgressMonitor monitor) throws HopException {
    return ExecutionDeleter.delete(this, olderThan, monitor);
  }

  /**
   * Get the execution state for an execution. Any large logging text associated with the requested
   * execution state is also loaded.
   *
   * @param executionId The id of the execution
   * @return The state of the execution or null if not found
   * @throws HopException In case there was a problem reading the state
   */
  ExecutionState getExecutionState(String executionId) throws HopException;

  /**
   * Get the execution state for an execution
   *
   * @param executionId The id of the execution
   * @param includeLogging Set to true if the logging text (can be big) also needs to be loaded.
   * @return The state of the execution or null if not found
   * @throws HopException In case there was a problem reading the state
   */
  ExecutionState getExecutionState(String executionId, boolean includeLogging) throws HopException;

  /**
   * Load the logging text of an execution state separately.
   *
   * @param executionId The id of the execution to look for.
   * @param sizeLimit The maximum amount of characters to load from the logging text. Set the limit
   *     to {@literal <=0} if you want to load everything up to a global limit of usually 20MB.
   * @return The complete logging text
   * @throws HopException
   */
  String getExecutionStateLoggingText(String executionId, int sizeLimit) throws HopException;

  /**
   * register output data for a given transform
   *
   * @param data
   * @throws HopException
   */
  void registerData(ExecutionData data) throws HopException;

  /**
   * Retrieve a list of execution IDs (log channel IDs) for all pipelines and workflows. The list is
   * reverse ordered by (start of) execution date.
   *
   * @param includeChildren set to true if you want to see child executions of workflows and
   *     pipelines.
   * @param limit the maximum number of IDs to retrieve or a value {@literal <=0} to get all IDs.
   * @return The list of execution IDs
   * @throws HopException in case something went wrong
   */
  List<String> getExecutionIds(boolean includeChildren, int limit) throws HopException;

  /**
   * Get the execution information for a specific execution ID. This is the execution information of
   * a workflow or pipeline.
   *
   * @param executionId The ID of the execution to look for
   * @return The Execution or null if nothing was found
   * @throws HopException in case something went wrong
   */
  Execution getExecution(String executionId) throws HopException;

  /**
   * Find all the child executions for a particular execution ID. For example if you want to know
   * the execution of a particular action you can use this method.
   *
   * @param parentExecutionId The parent execution ID
   * @return A list of executions or an empty list if nothing was found.
   * @throws HopException In case of an unexpected error.
   */
  List<Execution> findExecutions(String parentExecutionId) throws HopException;

  /**
   * Find the previous successful execution of a pipeline or workflow: the most recent one that
   * ended without failing and without being stopped. An execution that is still running is skipped,
   * so a pipeline that asks while it runs never gets itself back.
   *
   * @param executionType The type of execution to look for
   * @param name The name of the executor
   * @return The execution or null if no previous successful execution could be found.
   * @throws HopException
   */
  Execution findPreviousSuccessfulExecution(ExecutionType executionType, String name)
      throws HopException;

  /**
   * Find executions with a matcher. This will parse through all executions in the location.
   *
   * @param matcher The matcher to allow you to filter any execution from the system.
   * @return A list of executions or an empty list if nothing was found.
   * @throws HopException In case of an unexpected error.
   */
  List<Execution> findExecutions(IExecutionMatcher matcher) throws HopException;

  /**
   * Find execution IDs of pipelines and workflows. This method accepts a selector which will allow
   * implementations to be more efficient with the retrieval of execution IDs. For example, it would
   * be possible to look at states first to limit the list of IDs.
   *
   * @param selector The selection condition to apply to all available executions
   * @return The list of selected execution IDs.
   * @throws HopException In case something goes wrong
   */
  List<String> findExecutionIDs(IExecutionSelector selector) throws HopException;

  /**
   * Rows for the execution tree. Name, type, dates, and status are enough. The pipeline or workflow
   * document stays unread until that execution is opened. The default loads each id in full;
   * locations that store a summary separately override this.
   */
  default List<ListedExecution> listExecutions(IExecutionSelector selector) throws HopException {
    IExecutionSelector active = selector == null ? IExecutionSelector.ALL : selector;
    List<ListedExecution> listed = new ArrayList<>();
    for (String id : findExecutionIDs(active)) {
      Execution execution = getExecution(id);
      if (execution == null || !active.isSelected(execution)) {
        continue;
      }
      ExecutionState state = getExecutionState(id);
      if (!active.isSelected(state)) {
        continue;
      }
      listed.add(new ListedExecution(execution, state));
    }
    return listed;
  }

  /**
   * The rows of {@link #listExecutions(IExecutionSelector)}, up to {@link
   * IExecutionSelector#limit()}, and whether there can be older executions. The default supposes
   * there are when the list is full. A location that filters after its query has to override this.
   */
  default ExecutionListing listNewestExecutions(IExecutionSelector selector) throws HopException {
    IExecutionSelector active = selector == null ? IExecutionSelector.ALL : selector;
    List<ListedExecution> listed = listExecutions(active);
    return new ExecutionListing(listed, listed.size() >= active.limit());
  }

  /**
   * Get execution data for transforms or an action. The parent ID would typically be a pipeline ID,
   * and you'd get data for all the transforms. You can also get the execution data for specific
   * actions in a workflow (when finished).
   *
   * @param parentExecutionId The ID of the parent (pipeline) execution.
   * @param executionId The ID of the transforms (all transforms) or a specific action. Set this
   *     parameter to null if you want to collect all the data associated with the parent execution
   *     ID. This is for the Beam use case where we don't know up-front how many transforms are
   *     running or when they'll pop up.
   * @return The ExecutionData
   * @throws HopException In case something went wrong
   */
  ExecutionData getExecutionData(String parentExecutionId, String executionId) throws HopException;

  /**
   * Find the last execution of with a given type and name
   *
   * @param executionType The type to look for
   * @param name The name to match
   * @return The last execution or null if none could be found
   */
  Execution findLastExecution(ExecutionType executionType, String name) throws HopException;

  /**
   * Find children of an execution. A workflow can find child actions with this method.
   *
   * @param parentExecutionType The parent execution type (Workflow or Pipeline)
   * @param parentExecutionId The parent execution ID to look into
   * @return A list of IDs or an empty list if nothing could be found.
   * @throws HopException in case of a serialization error
   */
  List<String> findChildIds(ExecutionType parentExecutionType, String parentExecutionId)
      throws HopException;

  /**
   * The workflow or pipeline that owns {@code childId}. An execution written before Hop 2.20 stored
   * the action or transform that started it here. That id is now {@code launchedById} on {@link
   * Execution}.
   */
  String findParentId(String childId) throws HopException;

  /**
   * This object factory is needed to instantiate the correct plugin class based on the value of the
   * Object ID which is simply the object ID.
   */
  final class ExecutionInfoLocationObjectFactory implements IHopMetadataObjectFactory {

    @Override
    public Object createObject(String id, Object parentObject) throws HopException {
      PluginRegistry registry = PluginRegistry.getInstance();
      IPlugin plugin = registry.findPluginWithId(ExecutionInfoLocationPluginType.class, id);
      IExecutionInfoLocation location = registry.loadClass(plugin, IExecutionInfoLocation.class);
      // The ID is the key the location is stored under, not always a field of its own: without
      // it the location can't be saved again
      location.setPluginId(plugin.getIds()[0]);
      location.setPluginName(plugin.getName());
      return location;
    }

    @Override
    public List<String> getObjectIds() {
      return IHopMetadataObjectFactory.pluginIds(ExecutionInfoLocationPluginType.class);
    }

    @Override
    public String getObjectId(Object object) throws HopException {
      if (!(object instanceof IExecutionInfoLocation)) {
        throw new HopException(
            "Object is not of class IExecutionInfoLocation but of "
                + object.getClass().getName()
                + "'");
      }
      IExecutionInfoLocation location = (IExecutionInfoLocation) object;
      // An object created in code may not have its id yet: the registry knows it by its class
      String pluginId = location.getPluginId();
      if (Utils.isEmpty(pluginId)) {
        IPlugin plugin =
            PluginRegistry.getInstance().getPlugin(ExecutionInfoLocationPluginType.class, object);
        if (plugin == null) {
          throw new HopException(
              "Unable to determine the plugin id of execution information location class "
                  + object.getClass().getName());
        }
        pluginId = plugin.getIds()[0];
        location.setPluginId(pluginId);
        location.setPluginName(plugin.getName());
      }
      return pluginId;
    }
  }
}
