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

package org.apache.hop.neo4j.execution;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.InvocationTargetException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.IRunnableWithProgress;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.graph.GraphDatabaseMeta;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphDialect;
import org.apache.hop.core.graph.IGraphTransaction;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaAvroRecord;
import org.apache.hop.core.row.value.ValueMetaJson;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionDataSetMeta;
import org.apache.hop.execution.ExecutionDeleter;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateBuilder;
import org.apache.hop.execution.ExecutionStateComponentMetrics;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionMatcher;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.ListedExecution;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.neo4j.actions.index.IndexUpdate;
import org.apache.hop.neo4j.actions.index.Neo4jIndex;
import org.apache.hop.neo4j.actions.index.ObjectType;
import org.apache.hop.neo4j.actions.index.UpdateType;
import org.apache.hop.neo4j.bolt.Neo4jGraphDialect;
import org.apache.hop.neo4j.execution.builder.CypherCreateBuilder;
import org.apache.hop.neo4j.execution.builder.CypherDeleteBuilder;
import org.apache.hop.neo4j.execution.builder.CypherMergeBuilder;
import org.apache.hop.neo4j.execution.builder.CypherQueryBuilder;
import org.apache.hop.neo4j.execution.builder.CypherRelationshipBuilder;
import org.apache.hop.neo4j.execution.builder.ICypherBuilder;
import org.apache.hop.neo4j.execution.cache.NeoLocationCache;
import org.apache.hop.neo4j.logging.util.LoggingCore;
import org.apache.hop.neo4j.shared.CypherConnectionSelectionLine;
import org.apache.hop.neo4j.shared.NamedGraphConnection;
import org.apache.hop.neo4j.shared.NeoConnectionUtils;
import org.apache.hop.ui.core.dialog.EnterTextDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.ProgressMonitorDialog;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowClipboardDelegate;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.workflow.action.ActionMeta;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Shell;
import org.jetbrains.annotations.NotNull;

@GuiPlugin(description = "Neo4j execution information location GUI elements")
@ExecutionInfoLocationPlugin(
    id = "neo4j-location",
    name = "Graph database location",
    description = "Stores execution information in a graph database which speaks Cypher")
public class NeoExecutionInfoLocation implements IExecutionInfoLocation {
  private static final Class<?> PKG = NeoExecutionInfoLocation.class;

  public static final String EL_EXECUTION = "Execution";
  public static final String EP_ID = "id";
  public static final String EP_NAME = "name";
  public static final String EP_COPY_NR = "copyNr";
  public static final String EP_FILENAME = "filename";
  public static final String EP_PARENT_ID = "parentId";
  public static final String EP_LAUNCHED_BY_ID = "launchedById";
  public static final String EP_EXECUTION_TYPE = "executionType";
  public static final String EP_EXECUTOR_XML = "executorXml";
  public static final String EP_METADATA_JSON = "metadataJson";
  public static final String EP_RUN_CONFIG_NAME = "runConfigName";
  public static final String EP_LOG_LEVEL = "logLevel";
  public static final String EP_REGISTRATION_DATE = "registrationDate";
  public static final String EP_EXECUTION_START_DATE = "executionStartDate";

  /**
   * Set by graph logging ({@code HOP_GRAPH_LOGGING_CONNECTION}) on the Execution nodes it writes,
   * never by this location. Both write an Execution node with the same id, see issue #9055.
   */
  public static final String EP_LOGGING_NODE_TYPE = "type";

  /**
   * A Cypher condition which holds when node {@code variable} is an execution of this location.
   *
   * <p>Graph logging writes Execution nodes with the same ids as this location. Since Hop 2.21 both
   * write the same node (issue #9981): that node has the logging {@code type} and was registered
   * here, so it has a {@code parentId} (a child execution) or an {@code executorXml} (a top level
   * workflow or pipeline). Graph logging writes neither. Before 2.21 graph logging wrote a second
   * node per id, with a {@code type}, and the state updates of this location reached it as well.
   * Such a node has neither property and is not an execution of this location.
   *
   * @param variable The variable of the node in the statement
   * @return the condition, in parentheses
   */
  public static String locationNodeCondition(String variable) {
    return "("
        + variable
        + "."
        + EP_LOGGING_NODE_TYPE
        + " IS NULL OR "
        + variable
        + "."
        + EP_PARENT_ID
        + " IS NOT NULL OR "
        + variable
        + "."
        + EP_EXECUTOR_XML
        + " IS NOT NULL) ";
  }

  /**
   * The negation of {@link #locationNodeCondition(String)}: a node written by graph logging alone,
   * such as the second node per execution Hop 2.20 and before wrote. Without {@code NOT}, which
   * Apache AGE can't evaluate in every place.
   */
  public static String loggingNodeCondition(String variable) {
    return "("
        + variable
        + "."
        + EP_LOGGING_NODE_TYPE
        + " IS NOT NULL AND "
        + variable
        + "."
        + EP_PARENT_ID
        + " IS NULL AND "
        + variable
        + "."
        + EP_EXECUTOR_XML
        + " IS NULL) ";
  }

  // The status fields
  public static final String EP_LOGGING_TEXT = "loggingText";
  public static final String EP_STATUS_DESCRIPTION = "statusDescription";
  public static final String EP_UPDATE_TIME = "updateTime";
  public static final String EP_CHILD_IDS = "childIds";
  public static final String EP_FAILED = "failed";

  /** The structured failure, as JSON: one property, so a failure adds no indexes or nodes. */
  public static final String EP_FAILURE = "failure";

  public static final String EP_DETAILS = "details";
  public static final String EP_CONTAINER_ID = "containerId";
  public static final String EP_EXECUTION_END_DATE = "executionEndDate";

  public static final String CL_EXECUTION_METRIC = "ExecutionMetric";
  public static final String CP_ID = "id";
  public static final String CP_NAME = "name";
  public static final String CP_COPY_NR = "copyNr";
  public static final String CP_METRIC_KEY = "metricKey";
  public static final String CP_METRIC_VALUE = "metricValue";

  public static final String DL_EXECUTION_DATA = "ExecutionData";
  public static final String DP_PARENT_ID = "parentId";
  public static final String DP_OWNER_ID = "ownerId";
  public static final String DP_FINISHED = "finished";
  public static final String DP_EXECUTION_TYPE = "executionType";
  public static final String DP_COLLECTION_DATE = "collectionDate";

  public static final String ML_EXECUTION_DATA_SET_META = "ExecutionDataSetMeta";
  public static final String MP_PARENT_ID = "parentId";
  public static final String MP_OWNER_ID = "ownerId";
  public static final String MP_SET_KEY = "setKey";
  public static final String MP_NAME = "name";
  public static final String MP_COPY_NR = "copyNr";
  public static final String MP_DESCRIPTION = "description";
  public static final String MP_FIELD_NAME = "fieldName";
  public static final String MP_LOG_CHANNEL_ID = "logChannelId";
  public static final String MP_SAMPLE_DESCRIPTION = "sampleDescription";

  public static final String TL_EXECUTION_DATA_SET = "ExecutionDataSet";
  public static final String TP_PARENT_ID = "parentId";
  public static final String TP_OWNER_ID = "ownerId";
  public static final String TP_SET_KEY = "setKey";
  public static final String TP_ROW_META_JSON = "rowMetaJson";

  public static final String OL_EXECUTION_DATA_SET_ROW = "ExecutionDataSetRow";
  public static final String OP_PARENT_ID = "parentId";
  public static final String OP_OWNER_ID = "ownerId";
  public static final String OP_SET_KEY = "setKey";
  public static final String OP_ROW_NR = "rowNr";

  public static final String R_EXECUTES = "EXECUTES";
  public static final String R_HAS_DATA = "HAS_DATA";
  public static final String R_HAS_METADATA = "HAS_METADATA";
  public static final String R_HAS_DATASET = "HAS_DATASET";
  public static final String R_HAS_ROW = "HAS_ROW";
  public static final String R_HAS_METRIC = "HAS_METRIC";
  public static final String CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J =
      "Error getting execution from Neo4j";

  @HopMetadataProperty protected String pluginId;

  @HopMetadataProperty protected String pluginName;

  @GuiWidgetElement(
      id = "connectionName",
      order = "010",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.METADATA,
      metadata = GraphDatabaseMeta.class,
      metadataSelectionLine = CypherConnectionSelectionLine.class,
      toolTip = "i18n::NeoExecutionInfoLocation.Connection.Tooltip",
      label = "i18n::NeoExecutionInfoLocation.Connection.Label")
  @HopMetadataProperty(key = "connection")
  protected String connectionName;

  private transient ILogChannel log;
  private transient IGraphConnection connection;

  public NeoExecutionInfoLocation() {}

  public NeoExecutionInfoLocation(NeoExecutionInfoLocation location) {
    this.pluginId = location.pluginId;
    this.pluginName = location.pluginName;
    this.connectionName = location.connectionName;
  }

  @Override
  public NeoExecutionInfoLocation clone() {
    return new NeoExecutionInfoLocation(this);
  }

  @Override
  public void initialize(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    this.log = LogChannel.GENERAL;

    validateSettings();

    try {
      String realConnectionName = variables.resolve(connectionName);
      NamedGraphConnection graphConnection =
          NeoConnectionUtils.findGraphConnection(metadataProvider, realConnectionName);
      if (graphConnection == null) {
        throw new HopException("Unable to find graph database connection " + realConnectionName);
      }
      if (!graphConnection.getDialect().isCypher()) {
        throw new HopException(
            "The graph database of connection "
                + realConnectionName
                + " doesn't speak Cypher: it can't hold execution information");
      }

      // Connect to the database
      //
      this.connection = graphConnection.connect(log, variables);
    } catch (Exception e) {
      throw new HopException(
          "Error initializing graph database Execution Information location for connection "
              + connectionName,
          e);
    }
  }

  @Override
  public void close() throws HopException {
    try {
      if (connection != null) {
        connection.close();
      }
    } catch (Exception e) {
      throw new HopException("Error closing graph database execution information location", e);
    } finally {
      connection = null;
      // The cache is static and shared by every location in this JVM. A finished engine must
      // not keep serving its copy to the next reader.
      NeoLocationCache.clear();
    }
  }

  @Override
  public void clearCaches() {
    NeoLocationCache.clear();
  }

  @Override
  public void unBuffer(String executionId) {
    NeoLocationCache.remove(executionId);
  }

  /** Simply show the DDL to create the indexes */
  @GuiWidgetElement(
      id = "createIndexesButton",
      order = "020",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.BUTTON,
      label = "i18n::NeoExecutionInfoLocation.CreateIndexes.Label",
      toolTip = "i18n::NeoExecutionInfoLocation.CreateIndexes.Tooltip")
  public void createIndexesButton(Object object) {
    StringBuilder cypher = new StringBuilder();
    NamedGraphConnection graphConnection = null;
    try {
      String name = ((NeoExecutionInfoLocation) object).getConnectionName();
      if (StringUtils.isNotEmpty(name)) {
        graphConnection =
            NeoConnectionUtils.findGraphConnection(
                HopGui.getInstance().getMetadataProvider(),
                HopGui.getInstance().getVariables().resolve(name));
      }
    } catch (Exception e) {
      // Show the statements in the syntax of Neo4j
    }
    indexConnection = graphConnection;

    addIndex(cypher, "idx_execution_id", EL_EXECUTION, EP_ID);
    addIndex(cypher, "idx_execution_start_date", EL_EXECUTION, EP_EXECUTION_START_DATE);
    addIndex(cypher, "idx_execution_failed", EL_EXECUTION, EP_FAILED);
    addIndex(cypher, "idx_execution_parent_id", EL_EXECUTION, EP_PARENT_ID);
    addIndex(cypher, "idx_execution_launched_by_id", EL_EXECUTION, EP_LAUNCHED_BY_ID);
    addIndex(
        cypher,
        "idx_execution_metric_id",
        CL_EXECUTION_METRIC,
        CP_ID,
        CP_NAME,
        CP_COPY_NR,
        CP_METRIC_KEY);
    addIndex(cypher, "idx_execution_data_id", DL_EXECUTION_DATA, DP_PARENT_ID, DP_OWNER_ID);
    addIndex(
        cypher,
        "idx_execution_data_set_meta_id",
        ML_EXECUTION_DATA_SET_META,
        MP_PARENT_ID,
        MP_OWNER_ID,
        MP_SET_KEY);
    addIndex(
        cypher,
        "idx_execution_data_set_id",
        TL_EXECUTION_DATA_SET,
        TP_PARENT_ID,
        TP_OWNER_ID,
        TP_SET_KEY);
    addIndex(
        cypher,
        "idx_execution_data_set_row_id",
        OL_EXECUTION_DATA_SET_ROW,
        OP_PARENT_ID,
        OP_OWNER_ID,
        OP_SET_KEY);

    EnterTextDialog textDialog =
        new EnterTextDialog(
            HopGui.getInstance().getShell(),
            "Indexes DDL",
            "Here is the list of statements to execute for the graph database location",
            cypher.toString());
    textDialog.open();
  }

  /** The connection of the location whose index statements are shown, null for Neo4j syntax. */
  private transient NamedGraphConnection indexConnection;

  private void addIndex(StringBuilder cypher, String indexName, String label, String... keys) {
    assert keys != null && keys.length > 0 : "specify one or more keys";
    String statement =
        getCreateIndexStatement(
            HopGui.getInstance().getVariables(), indexConnection, indexName, label, List.of(keys));
    if (statement != null) {
      cypher.append(statement).append(Const.CR).append(";").append(Const.CR);
    }
  }

  /**
   * The statement creating an index on the given node properties, in the database's syntax. Null if
   * the database has no such indexes.
   */
  static String getCreateIndexStatement(
      IVariables variables,
      NamedGraphConnection graphConnection,
      String indexName,
      String label,
      List<String> keys) {
    IGraphDialect dialect =
        graphConnection == null
            ? Neo4jGraphDialect.INSTANCE
            : graphConnection.getDialect(variables);
    return dialect.getCreateNodeIndexStatement(indexName, label, keys);
  }

  /**
   * Merge the Execution nodes graph logging wrote next to the ones of this location before Hop 2.21
   * into this location's nodes (issue #9981).
   */
  @GuiWidgetElement(
      id = "mergeLoggingNodesButton",
      order = "025",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.BUTTON,
      label = "i18n::NeoExecutionInfoLocation.MergeLoggingNodes.Label",
      toolTip = "i18n::NeoExecutionInfoLocation.MergeLoggingNodes.Tooltip")
  public void mergeLoggingNodesButton(Object object) {
    HopGui hopGui = HopGui.getInstance();
    Shell shell = hopGui.getShell();
    try {
      String name =
          hopGui.getVariables().resolve(((NeoExecutionInfoLocation) object).getConnectionName());
      NamedGraphConnection graphConnection =
          StringUtils.isEmpty(name)
              ? null
              : NeoConnectionUtils.findGraphConnection(hopGui.getMetadataProvider(), name);
      if (graphConnection == null) {
        throw new HopException(
            BaseMessages.getString(PKG, "NeoExecutionInfoLocation.MergeLoggingNodes.NoConnection"));
      }
      try (IGraphConnection graph = graphConnection.connect(LogChannel.UI, hopGui.getVariables())) {
        long pairs = LoggingNodeMerger.countPairs(graph);
        if (pairs == 0) {
          showMergeMessage(
              shell,
              SWT.OK | SWT.ICON_INFORMATION,
              BaseMessages.getString(
                  PKG, "NeoExecutionInfoLocation.MergeLoggingNodes.NothingToDo"));
          return;
        }
        int answer =
            showMergeMessage(
                shell,
                SWT.YES | SWT.NO | SWT.ICON_QUESTION,
                BaseMessages.getString(
                    PKG,
                    "NeoExecutionInfoLocation.MergeLoggingNodes.Confirm",
                    Long.toString(pairs)));
        if ((answer & SWT.YES) == 0) {
          return;
        }

        long[] merged = new long[1];
        if (EnvironmentUtils.getInstance().isWeb()) {
          merged[0] = LoggingNodeMerger.mergeAll(graph, null, LoggingNodeMerger.DEFAULT_BATCH_SIZE);
        } else {
          IRunnableWithProgress operation =
              monitor -> {
                try {
                  merged[0] =
                      LoggingNodeMerger.mergeAll(
                          graph, monitor, LoggingNodeMerger.DEFAULT_BATCH_SIZE);
                } catch (HopException e) {
                  throw new InvocationTargetException(e, e.getMessage());
                }
              };
          new ProgressMonitorDialog(shell).run(true, operation);
        }
        showMergeMessage(
            shell,
            SWT.OK | SWT.ICON_INFORMATION,
            BaseMessages.getString(
                PKG,
                "NeoExecutionInfoLocation.MergeLoggingNodes.Done",
                Long.toString(merged[0]),
                Long.toString(LoggingNodeMerger.countPairs(graph))));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "NeoExecutionInfoLocation.MergeLoggingNodes.Title"),
          BaseMessages.getString(PKG, "NeoExecutionInfoLocation.MergeLoggingNodes.Error"),
          e);
    }
  }

  private static int showMergeMessage(Shell shell, int style, String message) {
    MessageBox box = new MessageBox(shell, style);
    box.setText(BaseMessages.getString(PKG, "NeoExecutionInfoLocation.MergeLoggingNodes.Title"));
    box.setMessage(message);
    return box.open();
  }

  /** Copy a Neo4j Indexes action to the clipboard */
  @GuiWidgetElement(
      id = "createIndexesAction",
      order = "030",
      parentId = ExecutionInfoLocation.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.BUTTON,
      label = "i18n::NeoExecutionInfoLocation.CreateIndexAction.Label",
      toolTip = "i18n::NeoExecutionInfoLocation.CreateIndexAction.Tooltip")
  public void copyIndexActionToClipboardButton(Object object) {
    try {
      Neo4jIndex neo4jIndex = new Neo4jIndex("Neo4j Index", null);

      String connectionName = ((NeoExecutionInfoLocation) object).getConnectionName();
      neo4jIndex.setConnectionName(connectionName);

      addIndex(neo4jIndex, "idx_execution_id", EL_EXECUTION, EP_ID);
      addIndex(neo4jIndex, "idx_execution_start_date", EL_EXECUTION, EP_EXECUTION_START_DATE);
      addIndex(neo4jIndex, "idx_execution_failed", EL_EXECUTION, EP_FAILED);
      addIndex(neo4jIndex, "idx_execution_parent_id", EL_EXECUTION, EP_PARENT_ID);
      addIndex(neo4jIndex, "idx_execution_launched_by_id", EL_EXECUTION, EP_LAUNCHED_BY_ID);
      addIndex(
          neo4jIndex,
          "idx_execution_metric_id",
          CL_EXECUTION_METRIC,
          CP_ID,
          CP_NAME,
          CP_COPY_NR,
          CP_METRIC_KEY);
      addIndex(neo4jIndex, "idx_execution_data_id", DL_EXECUTION_DATA, DP_PARENT_ID, DP_OWNER_ID);
      addIndex(
          neo4jIndex,
          "idx_execution_data_set_meta_id",
          ML_EXECUTION_DATA_SET_META,
          MP_PARENT_ID,
          MP_OWNER_ID,
          MP_SET_KEY);
      addIndex(
          neo4jIndex,
          "idx_execution_data_set_id",
          TL_EXECUTION_DATA_SET,
          TP_PARENT_ID,
          TP_OWNER_ID,
          TP_SET_KEY);
      addIndex(
          neo4jIndex,
          "idx_execution_data_set_row_id",
          OL_EXECUTION_DATA_SET_ROW,
          OP_PARENT_ID,
          OP_OWNER_ID,
          OP_SET_KEY);

      // Wrap it in an ActionMeta object
      //
      ActionMeta actionMeta = new ActionMeta(neo4jIndex);
      actionMeta.setLocation(50, 50);

      // Copy to clipboard
      HopGuiWorkflowClipboardDelegate.copyActionsToClipboard(List.of(actionMeta));

      // Show the message box
      //
      MessageBox box =
          new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText("Copied to clipboard");
      box.setMessage(
          "A Neo4j Index action was copied to the clipboard.  You can paste this in a workflow to make sure you have great performance when updating execution information in this graph database location.");
      box.open();
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          "Error",
          "Error copying Neo4j Index action to the clipboard",
          e);
    }
  }

  private void addIndex(Neo4jIndex neo4jIndex, String indexName, String label, String... keys) {
    StringBuilder properties = new StringBuilder();
    for (String key : keys) {
      if (!properties.isEmpty()) {
        properties.append(",");
      }
      properties.append(key);
    }
    IndexUpdate indexUpdate =
        new IndexUpdate(
            UpdateType.CREATE, ObjectType.NODE, indexName, label, properties.toString());
    neo4jIndex.getIndexUpdates().add(indexUpdate);
  }

  private void validateSettings() throws HopException {
    if (StringUtils.isEmpty(connectionName)) {
      throw new HopException("Please specify a Neo4j connection to send execution information to.");
    }
  }

  @Override
  public void registerExecution(Execution execution) throws HopException {
    synchronized (this) {
      try {
        if (StringUtils.isEmpty(execution.getName())) {
          throw new HopException("Please register executions with a name");
        }
        if (execution.getExecutionType() == null) {
          throw new HopException("Please register executions with an execution type");
        }

        connection.executeWrite(transaction -> registerNeo4jExecution(transaction, execution));
      } catch (Exception e) {
        throw new HopException("Error registering execution in Neo4j", e);
      }
    }
  }

  private boolean registerNeo4jExecution(IGraphTransaction transaction, Execution execution) {
    try {
      CypherMergeBuilder builder =
          CypherMergeBuilder.of()
              .withLabelAndKey(EL_EXECUTION, EP_ID, execution.getId())
              .withValue(EP_NAME, execution.getName())
              .withValue(EP_COPY_NR, execution.getCopyNr())
              .withValue(EP_FILENAME, execution.getFilename())
              .withValue(EP_PARENT_ID, execution.getParentId())
              .withValue(EP_LAUNCHED_BY_ID, execution.getLaunchedById())
              .withValue(EP_EXECUTION_TYPE, execution.getExecutionType().name())
              .withValue(EP_EXECUTOR_XML, execution.getExecutorXml())
              .withValue(EP_METADATA_JSON, execution.getMetadataJson())
              .withValue(EP_RUN_CONFIG_NAME, execution.getRunConfigurationName())
              .withValue(
                  EP_LOG_LEVEL,
                  execution.getLogLevel() == null ? null : execution.getLogLevel().getCode())
              .withValue(EP_REGISTRATION_DATE, execution.getRegistrationDate())
              .withValue(EP_EXECUTION_START_DATE, execution.getExecutionStartDate());
      execute(transaction, builder);

      // The action or transform that started this execution. Link that node when it is already
      // stored, and do not also link the owner: shortestPath would skip the launcher. A missing
      // launcher keeps the owner edge so the child is not orphaned.
      boolean launcherStored =
          StringUtils.isNotEmpty(execution.getLaunchedById())
              && !execution.getLaunchedById().equals(execution.getParentId())
              && executionNodeExists(transaction, execution.getLaunchedById());
      if (linkOwnerExecutes(execution.getParentId(), execution.getLaunchedById(), launcherStored)) {
        linkExecutes(transaction, execution.getParentId(), execution.getId());
      }
      if (launcherStored) {
        linkExecutes(transaction, execution.getLaunchedById(), execution.getId());
      }
      // A launcher stored after its child still has only the owner shortcut. Move EXECUTES onto
      // the launcher now that its node exists.
      if (StringUtils.isNotEmpty(execution.getId())) {
        run(transaction, relinkLaunchedChildrenCypher(), Map.of("id", execution.getId()));
      }

      // See if we need to cache this
      //
      NeoLocationCache.store(execution);

      // Transaction is automatically committed by executeWrite
      return true;
    } catch (Exception e) {
      // Transaction is automatically rolled back by executeWrite on exception
      throw new HopRuntimeException("Error registering new Execution in Neo4j", e);
    }
  }

  /**
   * Link {@code (parent)-[:EXECUTES]->(child)} only when the launcher was not linked. The owner
   * shortcut and the launcher edge together make {@code shortestPath} skip the action or transform.
   */
  static boolean linkOwnerExecutes(
      String parentId, String launchedById, boolean launcherNodeExists) {
    if (StringUtils.isEmpty(parentId)) {
      return false;
    }
    if (StringUtils.isEmpty(launchedById) || launchedById.equals(parentId)) {
      return true;
    }
    return !launcherNodeExists;
  }

  /**
   * Children already stored with {@code launchedById} equal to this execution get an EXECUTES edge
   * from this node, and the owner shortcut is removed. Actions have no {@code launchedById}, so
   * {@code (workflow)-[:EXECUTES]->(action)} stays.
   */
  static String relinkLaunchedChildrenCypher() {
    return "MATCH (launcher:"
        + EL_EXECUTION
        + " {"
        + EP_ID
        + ": $id}) "
        + "MATCH (child:"
        + EL_EXECUTION
        + ") "
        + "WHERE child."
        + EP_LAUNCHED_BY_ID
        + " = $id "
        + "AND child."
        + EP_PARENT_ID
        + " IS NOT NULL "
        + "AND child."
        + EP_PARENT_ID
        + " <> $id "
        + "MERGE (launcher)-[:"
        + R_EXECUTES
        + "]->(child) "
        + "WITH child "
        + "MATCH (owner:"
        + EL_EXECUTION
        + ")-[shortcut:"
        + R_EXECUTES
        + "]->(child) "
        + "WHERE owner."
        + EP_ID
        + " = child."
        + EP_PARENT_ID
        + " "
        + "DELETE shortcut";
  }

  /** {@code (from)-[:EXECUTES]->(to)} when both nodes are already stored. */
  private void linkExecutes(IGraphTransaction transaction, String fromId, String toId) {
    execute(
        transaction,
        CypherRelationshipBuilder.of()
            .withMatch(EL_EXECUTION, "e2", EP_ID, fromId)
            .withMatch(EL_EXECUTION, "e1", EP_ID, toId)
            .withMerge("e2", "e1", R_EXECUTES));
  }

  private boolean executionNodeExists(IGraphTransaction transaction, String executionId) {
    List<Map<String, Object>> found =
        execute(
            transaction,
            CypherQueryBuilder.of()
                .withLabelAndKey("n", EL_EXECUTION, EP_ID, executionId)
                .withReturnValues("n", EP_ID));
    return !found.isEmpty();
  }

  /**
   * Executions whose owner or launcher is {@code executionId}. {@code parentId} is the workflow or
   * pipeline. {@code launchedById} is the action or transform that started the execution.
   */
  static CypherQueryBuilder executionsWithParentOrLauncher(String executionId) {
    CypherQueryBuilder builder = CypherQueryBuilder.of().withLabelWithoutKey("n", EL_EXECUTION);
    builder.withExtraClause(
        "WHERE (n."
            + EP_PARENT_ID
            + " = $executionId OR n."
            + EP_LAUNCHED_BY_ID
            + " = $executionId) ");
    builder.parameters().put("executionId", executionId);
    return builder;
  }

  /**
   * Nodes removed per Neo4j transaction so one large sample does not exhaust transaction memory.
   */
  private static final int DELETE_BATCH_SIZE = 500;

  /**
   * Parent executions to delete, oldest first. A null cutoff matches every parent. An execution
   * with no start date is included.
   */
  static CypherQueryBuilder parentIdsToDelete(Date olderThan, int limit) {
    CypherQueryBuilder builder = CypherQueryBuilder.of().withLabelWithoutKey("n", EL_EXECUTION);
    builder.withWhereIsNull("n", EP_PARENT_ID);
    if (olderThan != null) {
      builder.withExtraClause(
          " AND (n."
              + EP_EXECUTION_START_DATE
              + " < $olderThan OR n."
              + EP_EXECUTION_START_DATE
              + " IS NULL) ");
      builder.parameters().put("olderThan", olderThan);
    }
    builder.withReturnValues("n", EP_ID);
    builder.withOrderBy("n", EP_EXECUTION_START_DATE, true);
    builder.withLimit(limit);
    return builder;
  }

  /** One batch of nodes that share a property value. */
  static CypherDeleteBuilder batchDelete(String label, String key, String value, int batchSize) {
    return CypherDeleteBuilder.of()
        .withMatch(label, "n", Map.of(key, value))
        .withBatchDetachDelete("n", batchSize);
  }

  @Override
  public int deleteExecutions(Date olderThan, IProgressMonitor monitor) throws HopException {
    synchronized (this) {
      int deleted = 0;
      int failed = 0;
      HopException firstFailure = null;
      while (monitor == null || !monitor.isCanceled()) {
        List<String> ids = readParentIds(olderThan, ExecutionDeleter.PAGE_SIZE);
        if (ids.isEmpty()) {
          break;
        }
        int removed = 0;
        for (String id : ids) {
          if (monitor != null && monitor.isCanceled()) {
            break;
          }
          if (monitor != null) {
            monitor.subTask("Deleting execution " + (deleted + removed + 1) + ": " + id);
          }
          try {
            if (deleteExecution(id)) {
              removed++;
            } else {
              failed++;
              if (firstFailure == null) {
                firstFailure = new HopException("Execution " + id + " was not deleted");
              }
            }
          } catch (Exception e) {
            failed++;
            if (firstFailure == null) {
              firstFailure = new HopException("Error deleting execution " + id + " in Neo4j", e);
            }
          }
        }
        deleted += removed;
        if (removed == 0) {
          break;
        }
      }
      ExecutionDeleter.throwIfFailed(deleted, failed, firstFailure);
      return deleted;
    }
  }

  private List<String> readParentIds(Date olderThan, int limit) throws HopException {
    try {
      return connection.executeRead(
          transaction -> {
            List<String> ids = new ArrayList<>();
            for (Map<String, Object> record :
                execute(transaction, parentIdsToDelete(olderThan, limit))) {
              ids.add(getString(record, EP_ID));
            }
            return ids;
          });
    } catch (Exception e) {
      throw new HopException("Error listing executions to delete in Neo4j", e);
    }
  }

  @Override
  public boolean deleteExecution(String executionId) throws HopException {
    synchronized (this) {
      try {
        for (String childId : findChildExecutionIds(executionId)) {
          deleteExecution(childId);
        }
        // Each label is its own series of transactions. One DETACH DELETE of every sample row
        // used to fail the transaction and leave the rest of the location in place.
        deleteLabelInBatches(OL_EXECUTION_DATA_SET_ROW, OP_PARENT_ID, executionId);
        deleteLabelInBatches(ML_EXECUTION_DATA_SET_META, MP_PARENT_ID, executionId);
        deleteLabelInBatches(TL_EXECUTION_DATA_SET, TP_PARENT_ID, executionId);
        deleteLabelInBatches(DL_EXECUTION_DATA, DP_PARENT_ID, executionId);
        deleteLabelInBatches(CL_EXECUTION_METRIC, CP_ID, executionId);
        connection.executeWrite(
            transaction -> {
              execute(
                  transaction,
                  CypherDeleteBuilder.of()
                      .withMatch(EL_EXECUTION, "n", Map.of(EP_ID, executionId))
                      .withDetachDelete("n"));
              return true;
            });
        return true;
      } catch (Exception e) {
        throw new HopException("Error deleting execution with id " + executionId + " in Neo4j", e);
      } finally {
        NeoLocationCache.remove(executionId);
      }
    }
  }

  private List<String> findChildExecutionIds(String parentExecutionId) throws HopException {
    try {
      return connection.executeRead(
          transaction -> {
            List<String> ids = new ArrayList<>();
            List<Map<String, Object>> result =
                execute(
                    transaction,
                    executionsWithParentOrLauncher(parentExecutionId).withReturnValues("n", EP_ID));
            for (Map<String, Object> record : result) {
              ids.add(getString(record, EP_ID));
            }
            return ids;
          });
    } catch (Exception e) {
      throw new HopException(
          "Error finding child executions of " + parentExecutionId + " in Neo4j", e);
    }
  }

  private void deleteLabelInBatches(String label, String key, String value) throws HopException {
    while (true) {
      int removed =
          connection.executeWrite(
              transaction ->
                  deletedCount(
                      execute(transaction, batchDelete(label, key, value, DELETE_BATCH_SIZE))));
      if (removed <= 0) {
        return;
      }
    }
  }

  /** Rows from {@code RETURN size(__batch) AS deleted}. An empty batch returns no row. */
  private static int deletedCount(List<Map<String, Object>> rows) {
    if (rows == null || rows.isEmpty()) {
      return 0;
    }
    Object value = rows.get(0).get("deleted");
    if (value instanceof Number number) {
      return number.intValue();
    }
    return value == null ? 0 : Integer.parseInt(value.toString());
  }

  @Override
  public Execution getExecution(String executionId) throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(transaction -> getNeo4jExecution(transaction, executionId));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private Execution getNeo4jExecution(IGraphTransaction transaction, String executionId) {
    // Check the cache
    //
    Execution execution = NeoLocationCache.getExecution(executionId);
    if (execution != null) {
      return execution;
    }

    CypherQueryBuilder builder =
        CypherQueryBuilder.of()
            .withLabelAndKey("n", EL_EXECUTION, EP_ID, executionId)
            .withReturnValues(
                "n",
                EP_NAME,
                EP_COPY_NR,
                EP_FILENAME,
                EP_PARENT_ID,
                EP_LAUNCHED_BY_ID,
                EP_EXECUTION_TYPE,
                EP_EXECUTOR_XML,
                EP_METADATA_JSON,
                EP_RUN_CONFIG_NAME,
                EP_LOG_LEVEL,
                EP_REGISTRATION_DATE,
                EP_EXECUTION_START_DATE,
                EP_LOGGING_NODE_TYPE);
    List<Map<String, Object>> result = run(transaction, builder.cypher(), builder.parameters());

    Map<String, Object> record = ownExecutionRecord(result);
    if (record == null) {
      return null;
    }

    execution = buildExecution(executionId, record);

    // Add it to the cache
    NeoLocationCache.store(execution);

    return execution;
  }

  /**
   * The row of the Execution node this location wrote, out of the nodes stored with one id. Neo4j
   * logging writes its own Execution node with the same id, and the order of the two rows depends
   * on the node ids Neo4j hands out. Prefer the node without the logging type. A node without an
   * execution type is not an execution of this location: it is skipped, so it is not read as one.
   *
   * @return the row to read, or null when no stored node is an execution of this location
   */
  static Map<String, Object> ownExecutionRecord(List<Map<String, Object>> records) {
    Map<String, Object> fallback = null;
    for (Map<String, Object> record : records) {
      if (record.get("n." + EP_EXECUTION_TYPE) == null) {
        continue;
      }
      if (record.get("n." + EP_LOGGING_NODE_TYPE) == null) {
        return record;
      }
      if (fallback == null) {
        fallback = record;
      }
    }
    return fallback;
  }

  private @NotNull Execution buildExecution(String executionId, Map<String, Object> record) {
    return ExecutionBuilder.of()
        .withId(executionId)
        .withParentId(getString(record, EP_PARENT_ID))
        .withLaunchedById(getString(record, EP_LAUNCHED_BY_ID))
        .withName(getString(record, EP_NAME))
        .withCopyNr(getString(record, EP_COPY_NR))
        .withFilename(getString(record, EP_FILENAME))
        .withExecutorType(ExecutionType.valueOf(getString(record, EP_EXECUTION_TYPE)))
        .withExecutorXml(getString(record, EP_EXECUTOR_XML))
        .withMetadataJson(getString(record, EP_METADATA_JSON))
        .withRunConfigurationName(getString(record, EP_RUN_CONFIG_NAME))
        .withLogLevel(LogLevel.lookupCode(getString(record, EP_LOG_LEVEL)))
        .withRegistrationDate(getDate(record, EP_REGISTRATION_DATE))
        .withExecutionStartDate(getDate(record, EP_EXECUTION_START_DATE))
        .build();
  }

  @Override
  public List<String> getExecutionIds(boolean includeChildren, int limit) throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> getNeo4jExecutionIds(transaction, includeChildren, limit));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private List<String> getNeo4jExecutionIds(
      IGraphTransaction transaction, boolean includeChildren, int limit) {
    List<String> ids = new ArrayList<>();

    CypherQueryBuilder builder =
        CypherQueryBuilder.of().withLabelWithoutKey("n", EL_EXECUTION) // Get all nodes
        ;
    if (!includeChildren) {
      builder.withWhereIsNull("n", EP_PARENT_ID);
      builder.withExtraClause("AND " + locationNodeCondition("n"));
    } else {
      builder.withExtraClause("WHERE " + locationNodeCondition("n"));
    }
    builder
        .withReturnValues("n", EP_ID) // Just return the execution ID
        .withOrderBy("n", EP_REGISTRATION_DATE, false)
        .withLimit(limit);

    List<Map<String, Object>> result = run(transaction, builder.cypher(), Map.of());
    for (Map<String, Object> record : result) {
      ids.add(getString(record, EP_ID));
    }
    return ids;
  }

  @Override
  public List<String> findExecutionIDs(IExecutionSelector selector) throws HopException {
    return listExecutions(selector).stream().map(listed -> listed.execution().getId()).toList();
  }

  /** One query lists the executions: the rows have everything the execution tree shows. */
  private ExecutionListing listNeo4jExecutions(
      IGraphTransaction transaction, IExecutionSelector selector) {
    CypherQueryBuilder builder = listQuery(selector);
    return readableExecutions(run(transaction, builder.cypher(), builder.parameters()), selector);
  }

  static CypherQueryBuilder listQuery(IExecutionSelector selector) {
    CypherQueryBuilder builder =
        CypherQueryBuilder.of().withLabelAndKeys("n", EL_EXECUTION, Map.of());

    // Can we push down some selector parameters?
    //
    if (selector.isSelectingByUuid()) {
      // We filter by execution ID on the nodes because the filter text is a UUID.
      // An exact execution-ID match overrides every other filter (time window,
      // parent/child, type and status) so the execution is found regardless of age.
      //
      builder.withWhereEquals(true, "n", EP_ID, "pId", selector.filterText());
      builder.withExtraClause("AND " + locationNodeCondition("n"));
    } else {
      boolean firstCondition = true;
      if (selector.isSelectingParents()) {
        builder.withWhereIsNull(firstCondition, "n", EP_PARENT_ID);
        firstCondition = false;
      }
      if (selector.isSelectingFailed()) {
        builder.withWhereEquals(firstCondition, "n", EP_FAILED, "pFailed", true);
        firstCondition = false;
      }
      if (selector.isSelectingRunning()) {
        builder.withWhereEquals(firstCondition, "n", EP_STATUS_DESCRIPTION, "pStatus", "Running");
        firstCondition = false;
      }
      if (selector.isSelectingFinished()) {
        builder.withWhereContains(
            firstCondition, "n", EP_STATUS_DESCRIPTION, "pStatus", "Finished");
        firstCondition = false;
      }
      if (selector.isSelectingWorkflows()) {
        builder.withWhereEquals(firstCondition, "n", EP_EXECUTION_TYPE, "pType", "Workflow");
      } else if (selector.isSelectingPipelines()) {
        builder.withWhereEquals(firstCondition, "n", EP_EXECUTION_TYPE, "pType", "Pipeline");
      } else {
        if (firstCondition) {
          builder.withExtraClause(" WHERE ");
        } else {
          builder.withExtraClause(" AND ");
        }
        builder.withExtraClause("n." + EP_EXECUTION_TYPE + " IN [ 'Workflow', 'Pipeline' ]");
      }
      // Not the second node per execution graph logging wrote before Hop 2.21 (issue #9981)
      //
      builder.withExtraClause("AND " + locationNodeCondition("n"));
      LastPeriod dateFilter = selector.startDateFilter();
      if (dateFilter != null && dateFilter != LastPeriod.NONE) {
        builder.withExtraClause(" AND n." + EP_EXECUTION_START_DATE + " >= $fromStartDate ");
        builder.parameters().put("fromStartDate", dateFilter.calculateStartDate());
      }
      String filterText = selector.filterText();
      if (StringUtils.isNotEmpty(filterText)
          && !DefaultExecutionSelector.canMatchStartDate(filterText)) {
        builder.withExtraClause(
            " AND (toLower(n."
                + EP_NAME
                + ") CONTAINS $pNameText OR n."
                + EP_ID
                + " CONTAINS $pIdText) ");
        builder.parameters().put("pNameText", filterText.toLowerCase());
        builder.parameters().put("pIdText", filterText);
      }
    }

    // The properties to return
    builder.withReturnValues(
        "n",
        EP_ID,
        EP_NAME,
        EP_COPY_NR,
        EP_FILENAME,
        EP_PARENT_ID,
        EP_LAUNCHED_BY_ID,
        EP_EXECUTION_TYPE,
        EP_EXECUTOR_XML,
        EP_METADATA_JSON,
        EP_RUN_CONFIG_NAME,
        EP_LOG_LEVEL,
        EP_REGISTRATION_DATE,
        EP_EXECUTION_START_DATE,
        EP_STATUS_DESCRIPTION,
        EP_UPDATE_TIME,
        EP_CHILD_IDS,
        EP_FAILED,
        EP_DETAILS,
        EP_CONTAINER_ID,
        EP_EXECUTION_END_DATE);

    // ORDER BY executionStartDate DESC
    builder.withOrderBy("n", EP_EXECUTION_START_DATE, false);
    // One more than the limit shows whether there are older executions
    builder.withLimit(selector.limit() + 1);
    return builder;
  }

  /**
   * The executions of one list result that can be read. A node that cannot be read is skipped, so
   * the other executions still show (issue #9039).
   */
  ExecutionListing readableExecutions(
      List<Map<String, Object>> records, IExecutionSelector selector) {
    boolean more = records.size() > selector.limit();
    List<ListedExecution> listed = new ArrayList<>();
    for (Map<String, Object> record : more ? records.subList(0, selector.limit()) : records) {
      String executionId = getString(record, EP_ID);
      try {
        Execution execution = buildExecution(executionId, record);
        ExecutionState state = buildExecutionState(executionId, record, "");
        if (selector.isSelected(execution) && selector.isSelected(state)) {
          listed.add(new ListedExecution(execution, state));
        }
      } catch (Exception e) {
        logReadError(executionId, e);
      }
    }
    return new ExecutionListing(listed, more);
  }

  @Override
  public List<ListedExecution> listExecutions(IExecutionSelector selector) throws HopException {
    return listNewestExecutions(selector).executions();
  }

  @Override
  public ExecutionListing listNewestExecutions(IExecutionSelector selector) throws HopException {
    IExecutionSelector active = selector == null ? IExecutionSelector.ALL : selector;
    synchronized (this) {
      try {
        return connection.executeRead(transaction -> listNeo4jExecutions(transaction, active));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private void logReadError(String executionId, Exception e) {
    if (log != null) {
      log.logError("Error reading execution " + executionId + " from Neo4j (non-fatal)", e);
    }
  }

  @Override
  public void updateExecutionState(ExecutionState executionState) throws HopException {
    synchronized (this) {
      try {
        if (StringUtils.isEmpty(executionState.getName())) {
          throw new HopException("Please update execution states with a name");
        }
        if (executionState.getExecutionType() == null) {
          throw new HopException("Please update execution states with an execution type");
        }

        connection.executeWrite(
            transaction -> updateNeo4jExecutionState(transaction, executionState));
      } catch (Exception e) {
        throw new HopException("Error updating execution state in Neo4j", e);
      }
    }
  }

  private boolean updateNeo4jExecutionState(IGraphTransaction transaction, ExecutionState state) {
    try {
      // Update information in the Execution node
      //
      CypherMergeBuilder stateCypherBuilder =
          CypherMergeBuilder.of()
              .withLabelAndKey(EL_EXECUTION, EP_ID, state.getId())
              .withValue(EP_STATUS_DESCRIPTION, state.getStatusDescription())
              .withValue(EP_LOGGING_TEXT, state.getLoggingText())
              .withValue(EP_EXECUTION_TYPE, state.getExecutionType().name())
              .withValue(EP_UPDATE_TIME, state.getUpdateTime())
              .withValue(EP_CHILD_IDS, state.getChildIds())
              .withValue(EP_FAILED, state.isFailed())
              .withValue(EP_FAILURE, failureToJson(state.getFailure()))
              .withValue(EP_DETAILS, state.getDetails())
              .withValue(EP_CONTAINER_ID, state.getContainerId())
              .withValue(EP_EXECUTION_END_DATE, state.getExecutionEndDate());
      run(transaction, stateCypherBuilder.cypher(), stateCypherBuilder.parameters());

      // Save the metrics as well...
      //
      if (state.getMetrics() != null) {
        for (ExecutionStateComponentMetrics metric : state.getMetrics()) {
          // Save all the metrics in this map in there...
          //
          for (String metricKey : metric.getMetrics().keySet()) {
            Map<String, Object> metricKeys = new HashMap<>();
            metricKeys.put(CP_ID, state.getId());
            metricKeys.put(CP_NAME, Const.NVL(metric.getComponentName(), ""));
            metricKeys.put(CP_COPY_NR, Const.NVL(metric.getComponentCopy(), "0"));
            metricKeys.put(CP_METRIC_KEY, metricKey);
            CypherMergeBuilder metricBuilder =
                CypherMergeBuilder.of()
                    .withLabelAndKeys(CL_EXECUTION_METRIC, metricKeys)
                    .withValue(CP_METRIC_VALUE, metric.getMetrics().get(metricKey));
            execute(transaction, metricBuilder);
            CypherRelationshipBuilder relationshipBuilder =
                CypherRelationshipBuilder.of()
                    .withMatch(EL_EXECUTION, "e", EP_ID, state.getId())
                    .withMatch(CL_EXECUTION_METRIC, "m", metricKeys)
                    .withMerge("e", "m", R_HAS_METRIC);
            execute(transaction, relationshipBuilder);
          }
        }
      }

      NeoLocationCache.store(state);
      return true;
    } catch (Exception e) {
      throw new HopRuntimeException("Error updating the state of an execution in Neo4j", e);
    }
  }

  @Override
  public ExecutionState getExecutionState(String executionId) throws HopException {
    return getExecutionState(executionId, true);
  }

  @Override
  public ExecutionState getExecutionState(String executionId, boolean includeLogging)
      throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> getNeo4jExecutionState(transaction, executionId, includeLogging));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private ExecutionState getNeo4jExecutionState(
      IGraphTransaction transaction, String executionId, boolean includeLogging) {
    // Check the cache first
    ExecutionState cachedState = NeoLocationCache.getExecutionState(executionId);
    if (cachedState != null) {
      return cachedState;
    }

    CypherQueryBuilder executionBuilder =
        CypherQueryBuilder.of()
            .withLabelAndKey("n", EL_EXECUTION, EP_ID, executionId)
            .withReturnValues(
                "n",
                EP_NAME,
                EP_EXECUTION_TYPE,
                EP_COPY_NR,
                EP_PARENT_ID,
                EP_LOGGING_TEXT,
                EP_STATUS_DESCRIPTION,
                EP_UPDATE_TIME,
                EP_CHILD_IDS,
                EP_FAILED,
                EP_FAILURE,
                EP_DETAILS,
                EP_CONTAINER_ID,
                EP_EXECUTION_END_DATE,
                EP_LOGGING_NODE_TYPE);
    List<Map<String, Object>> result =
        run(transaction, executionBuilder.cypher(), executionBuilder.parameters());

    Map<String, Object> record = ownExecutionRecord(result);
    if (record == null) {
      return null;
    }

    // Only load logging text if we're asking for it specifically.
    //
    String loggingText = null;
    if (includeLogging) {
      loggingText = getString(record, EP_LOGGING_TEXT);
    }

    ExecutionState state = buildExecutionState(executionId, record, loggingText);

    // Add the metrics to the state...
    //
    List<Map<String, Object>> metricsResult =
        execute(
            transaction,
            CypherQueryBuilder.of()
                .withLabelAndKeys("n", CL_EXECUTION_METRIC, Map.of(CP_ID, executionId))
                .withReturnValues("n", CP_NAME, CP_COPY_NR, CP_METRIC_KEY, CP_METRIC_VALUE));

    Map<String, ExecutionStateComponentMetrics> metricsMap = new HashMap<>();

    for (Map<String, Object> metricsRecord : metricsResult) {
      String componentName = getString(metricsRecord, CP_NAME);
      String componentCopy = getString(metricsRecord, CP_COPY_NR);
      String componentKey = componentName + "." + componentCopy;
      String metricKey = getString(metricsRecord, CP_METRIC_KEY);
      Long metricValue = getLong(metricsRecord, CP_METRIC_VALUE);
      if (metricValue != null) {
        // Add it to the map...
        //
        ExecutionStateComponentMetrics metric =
            metricsMap.computeIfAbsent(
                componentKey,
                f -> new ExecutionStateComponentMetrics(componentName, componentCopy));

        // Add the value
        metric.getMetrics().put(metricKey, metricValue);
      }
    }

    state.setMetrics(new ArrayList<>(metricsMap.values()));

    // Save it in the cache
    //
    NeoLocationCache.store(state);

    return state;
  }

  private @NotNull ExecutionState buildExecutionState(
      String executionId, Map<String, Object> record, String loggingText) {
    return ExecutionStateBuilder.of()
        .withId(executionId)
        .withName(getString(record, EP_NAME))
        .withCopyNr(getString(record, EP_COPY_NR))
        .withParentId(getString(record, EP_PARENT_ID))
        .withLoggingText(loggingText)
        .withExecutionType(ExecutionType.valueOf(getString(record, EP_EXECUTION_TYPE)))
        .withStatusDescription(getString(record, EP_STATUS_DESCRIPTION))
        .withUpdateTime(getDate(record, EP_UPDATE_TIME))
        .withChildIds(getList(record, EP_CHILD_IDS))
        .withFailed(getBoolean(record, EP_FAILED))
        .withFailure(failureFromJson(getString(record, EP_FAILURE)))
        .withDetails(getMap(record, EP_DETAILS))
        .withContainerId(getString(record, EP_CONTAINER_ID))
        .withExecutionEndDate(getDate(record, EP_EXECUTION_END_DATE))
        .build();
  }

  @Override
  public String getExecutionStateLoggingText(String executionId, int sizeLimit)
      throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> getNeo4jExecutionStateLoggingText(transaction, executionId, sizeLimit));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private String getNeo4jExecutionStateLoggingText(
      IGraphTransaction transaction, String executionId, int sizeLimit) {
    CypherQueryBuilder executionBuilder =
        CypherQueryBuilder.of()
            .withLabelAndKey("n", EL_EXECUTION, EP_ID, executionId)
            .withReturnValues("n", EP_LOGGING_TEXT, EP_EXECUTION_TYPE, EP_LOGGING_NODE_TYPE);
    List<Map<String, Object>> result =
        run(transaction, executionBuilder.cypher(), executionBuilder.parameters());

    Map<String, Object> record = ownExecutionRecord(result);
    if (record == null) {
      return null;
    }

    // Only return the string up to the size limit
    //
    String loggingText = getString(record, EP_LOGGING_TEXT);
    if (loggingText == null) {
      return null;
    }
    if (sizeLimit <= 0) {
      return loggingText;
    }
    // Return at most 20MB
    //
    return loggingText.substring(0, Math.min(sizeLimit, loggingText.length()));
  }

  @Override
  public List<Execution> findExecutions(String parentExecutionId) throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> findNeo4jExecutions(transaction, parentExecutionId));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  /**
   * Go over the executions and match those with type and name. They are reverse ordered by date so
   * we look for the first in the list that doesn't have a failed state.
   *
   * @param executionType The type of execution to look for
   * @param name The name of the executor
   * @return The previous successful execution
   * @throws HopException In case something went wrong finding the execution
   */
  @Override
  public Execution findPreviousSuccessfulExecution(ExecutionType executionType, String name)
      throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> findNeo4jPreviousSuccessfulExecution(transaction, executionType, name));
      } catch (Exception e) {
        throw new HopException("Error find previous successful execution in Neo4j", e);
      }
    }
  }

  private Execution findNeo4jPreviousSuccessfulExecution(
      IGraphTransaction transaction, ExecutionType executionType, String name) {
    List<Execution> executions =
        findNeo4jExecutions(
            transaction, e -> e.getExecutionType() == executionType && name.equals(e.getName()));
    for (Execution execution : executions) {
      ExecutionState executionState = getNeo4jExecutionState(transaction, execution.getId(), false);
      if (executionState != null && executionState.isFinishedSuccessfully()) {
        return execution;
      }
    }
    return null;
  }

  /**
   * Executions owned by this id, or started by the action or transform with this id.
   *
   * @param transaction The read transaction to use
   * @param parentExecutionId The owner or launcher execution ID
   * @return The list of executions or an empty list if nothing was found
   */
  private List<Execution> findNeo4jExecutions(
      IGraphTransaction transaction, String parentExecutionId) {
    List<Execution> executions = new ArrayList<>();

    List<Map<String, Object>> result =
        execute(
            transaction,
            executionsWithParentOrLauncher(parentExecutionId).withReturnValues("n", EP_ID));
    for (Map<String, Object> record : result) {
      String executionId = getString(record, EP_ID);

      try {
        Execution execution = getNeo4jExecution(transaction, executionId);
        if (execution != null) {
          executions.add(execution);
        }
      } catch (Exception e) {
        logReadError(executionId, e);
      }
    }
    return executions;
  }

  @Override
  public List<Execution> findExecutions(IExecutionMatcher matcher) throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(transaction -> findNeo4jExecutions(transaction, matcher));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private List<Execution> findNeo4jExecutions(
      IGraphTransaction transaction, IExecutionMatcher matcher) {
    List<Execution> executions = new ArrayList<>();

    // Get all
    List<String> ids = getNeo4jExecutionIds(transaction, true, 0);
    for (String id : ids) {
      try {
        Execution execution = getNeo4jExecution(transaction, id);
        if (execution != null && matcher.matches(execution)) {
          executions.add(execution);
        }
      } catch (Exception e) {
        logReadError(id, e);
      }
    }
    return executions;
  }

  @Override
  public void registerData(ExecutionData data) throws HopException {
    synchronized (this) {
      try {
        connection.executeWrite(transaction -> registerNeo4jData(transaction, data));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private boolean registerNeo4jData(IGraphTransaction transaction, ExecutionData data) {
    try {
      if (data == null) {
        throw new HopRuntimeException("no execution data provided");
      }
      if (data.getExecutionType() == null) {
        throw new HopRuntimeException("execution data has no type");
      }
      if (StringUtils.isEmpty(data.getParentId()) || StringUtils.isEmpty(data.getOwnerId())) {
        throw new HopRuntimeException(
            "Execution data is missing parentId or ownerId (parentId="
                + data.getParentId()
                + ", ownerId="
                + data.getOwnerId()
                + ")");
      }

      // We'll not cache this data as it can be a lot.

      // Merge the ExecutionData node
      //
      CypherMergeBuilder stateCypherBuilder =
          CypherMergeBuilder.of()
              .withLabelAndKeys(
                  DL_EXECUTION_DATA,
                  Map.of(DP_PARENT_ID, data.getParentId(), DP_OWNER_ID, data.getOwnerId()))
              .withValue(DP_EXECUTION_TYPE, data.getExecutionType().name())
              .withValue(DP_FINISHED, data.isFinished())
              .withValue(DP_COLLECTION_DATE, data.getCollectionDate());
      execute(transaction, stateCypherBuilder);

      // Merge the relationship between Execution and ExecutionData and ExecutionState
      //
      CypherRelationshipBuilder executionDataRelCypherBuilder =
          CypherRelationshipBuilder.of()
              .withMatch(EL_EXECUTION, "n", EP_ID, data.getParentId())
              .withMatch(
                  DL_EXECUTION_DATA,
                  "d",
                  Map.of(DP_PARENT_ID, data.getParentId(), DP_OWNER_ID, data.getOwnerId()))
              .withMerge("n", "d", R_HAS_DATA);
      execute(transaction, executionDataRelCypherBuilder);

      // Do we have metadata directly at the top level of the execution data?
      //
      ExecutionDataSetMeta dataSetMeta = data.getDataSetMeta();
      if (dataSetMeta != null) {
        saveDataSetMeta(transaction, data.getParentId(), data.getOwnerId(), dataSetMeta);

        // Also save the relationship between the execution data and the metadata
        //
        execute(
            transaction,
            CypherRelationshipBuilder.of()
                .withMatch(
                    DL_EXECUTION_DATA,
                    "s",
                    Map.of(DP_PARENT_ID, data.getParentId(), DP_OWNER_ID, data.getOwnerId()))
                .withMatch(
                    ML_EXECUTION_DATA_SET_META,
                    "m",
                    Map.of(
                        MP_PARENT_ID,
                        data.getParentId(),
                        MP_OWNER_ID,
                        data.getOwnerId(),
                        MP_SET_KEY,
                        dataSetMeta.getSetKey()))
                .withMerge("s", "m", R_HAS_METADATA));
      }

      // Do we have any data sets?
      //
      for (String setKey : data.getDataSets().keySet()) {
        RowBuffer rowBuffer = data.getDataSets().get(setKey);
        ExecutionDataSetMeta setMeta = data.getSetMetaData().get(setKey);
        if (setMeta == null) {
          log.logError("Skipping execution data set '" + setKey + "': no metadata");
          continue;
        }
        saveNeo4jRowsAndMeta(
            transaction, data.getParentId(), data.getOwnerId(), rowBuffer, setMeta);
      }

      // Transaction is automatically committed by executeWrite
      return true;
    } catch (Exception e) {
      // Transaction is automatically rolled back by executeWrite on exception
      throw new HopRuntimeException("Error registering execution data to Neo4j", e);
    }
  }

  private void saveNeo4jRowsAndMeta(
      IGraphTransaction transaction,
      String parentId,
      String ownerId,
      RowBuffer rowBuffer,
      ExecutionDataSetMeta setMeta) {

    try {
      if (rowBuffer == null || rowBuffer.getRowMeta() == null) {
        // Normal for a transform that has not written a sampled row (yet), on every save.
        if (log.isDebug()) {
          log.logDebug(
              "Skipping execution data set without row metadata: "
                  + (setMeta == null ? "?" : setMeta.getSetKey()));
        }
        return;
      }
      IRowMeta rowMeta = rowBuffer.getRowMeta();
      String rowMetaJson = JsonRowMeta.toJson(rowMeta);

      // Save the Execution Data Set node
      //
      execute(
          transaction,
          CypherMergeBuilder.of()
              .withLabelAndKeys(
                  TL_EXECUTION_DATA_SET,
                  Map.of(
                      TP_PARENT_ID,
                      parentId,
                      TP_OWNER_ID,
                      ownerId,
                      TP_SET_KEY,
                      setMeta.getSetKey()))
              .withValue(TP_ROW_META_JSON, rowMetaJson));

      // Create a relationship between the execution data and the data set
      //
      execute(
          transaction,
          CypherRelationshipBuilder.of()
              .withMatch(
                  DL_EXECUTION_DATA, "d", Map.of(DP_PARENT_ID, parentId, DP_OWNER_ID, ownerId))
              .withMatch(
                  TL_EXECUTION_DATA_SET,
                  "s",
                  Map.of(
                      TP_PARENT_ID,
                      parentId,
                      TP_OWNER_ID,
                      ownerId,
                      TP_SET_KEY,
                      setMeta.getSetKey()))
              .withMerge("d", "s", R_HAS_DATASET));

      // Save the metadata for this data set
      //
      saveDataSetMeta(transaction, parentId, ownerId, setMeta);

      // Create the relationship between this data set and the metadata
      //
      execute(
          transaction,
          CypherRelationshipBuilder.of()
              .withMatch(
                  TL_EXECUTION_DATA_SET,
                  "s",
                  Map.of(
                      TP_PARENT_ID,
                      parentId,
                      TP_OWNER_ID,
                      ownerId,
                      TP_SET_KEY,
                      setMeta.getSetKey()))
              .withMatch(
                  ML_EXECUTION_DATA_SET_META,
                  "m",
                  Map.of(
                      MP_PARENT_ID,
                      parentId,
                      MP_OWNER_ID,
                      ownerId,
                      MP_SET_KEY,
                      setMeta.getSetKey()))
              .withMerge("s", "m", R_HAS_METADATA));

      // Now save rows for this data set
      //
      // First delete old rows
      //
      execute(
          transaction,
          CypherDeleteBuilder.of()
              .withMatch(
                  TL_EXECUTION_DATA_SET,
                  "s",
                  Map.of(
                      TP_PARENT_ID,
                      parentId,
                      TP_OWNER_ID,
                      ownerId,
                      TP_SET_KEY,
                      setMeta.getSetKey()))
              .withMatch(
                  OL_EXECUTION_DATA_SET_ROW,
                  "r",
                  Map.of(
                      OP_PARENT_ID,
                      parentId,
                      OP_OWNER_ID,
                      ownerId,
                      OP_SET_KEY,
                      setMeta.getSetKey()))
              .withRelationshipMatch(R_HAS_ROW, "rel", "s", "r")
              .withDelete("r", "rel"));
      // Add the new rows
      //
      int nrErrors = 0;
      for (int rowNr = 1; rowNr <= rowBuffer.getBuffer().size(); rowNr++) {
        Object[] row = rowBuffer.getBuffer().get(rowNr - 1);
        CypherCreateBuilder builder =
            CypherCreateBuilder.of()
                .withLabelAndKeys(
                    OL_EXECUTION_DATA_SET_ROW,
                    Map.of(
                        OP_PARENT_ID,
                        parentId,
                        OP_OWNER_ID,
                        ownerId,
                        OP_SET_KEY,
                        setMeta.getSetKey(),
                        OP_ROW_NR,
                        rowNr));
        for (int v = 0; v < rowMeta.size(); v++) {
          IValueMeta valueMeta = rowMeta.getValueMeta(v);
          Object valueData = null;
          try {
            if (valueMeta.getType() == IValueMeta.TYPE_AVRO) {
              // A GenericRecord is not a Neo4j property. Store the same length-prefixed bytes the
              // row codec writes into an execution-data blob.
              valueData = row[v] == null ? null : ValueMetaAvroRecord.encodeRecord(row[v]);
            } else {
              valueData = valueMeta.getNativeDataType(row[v]);
            }
          } catch (Exception e) {
            if (nrErrors++ < 10) {
              log.logError(
                  "Data conversion error (max 10) in field "
                      + valueMeta.getName()
                      + " of data set: "
                      + setMeta,
                  e);
            }
          }
          builder.withValue("field" + v, valueData);
        }
        execute(transaction, builder);

        // Create a relationship from the data set to this row
        //
        execute(
            transaction,
            CypherRelationshipBuilder.of()
                .withMatch(
                    TL_EXECUTION_DATA_SET,
                    "s",
                    Map.of(
                        TP_PARENT_ID,
                        parentId,
                        TP_OWNER_ID,
                        ownerId,
                        TP_SET_KEY,
                        setMeta.getSetKey()))
                .withMatch(
                    OL_EXECUTION_DATA_SET_ROW,
                    "r",
                    Map.of(
                        OP_PARENT_ID,
                        parentId,
                        OP_OWNER_ID,
                        ownerId,
                        OP_SET_KEY,
                        setMeta.getSetKey(),
                        OP_ROW_NR,
                        rowNr))
                .withCreate("s", "r", R_HAS_ROW));
      }
    } catch (Exception e) {
      throw new HopRuntimeException("Error saving rows and their metadata in Neo4j", e);
    }
  }

  private void saveDataSetMeta(
      IGraphTransaction transaction,
      String parentId,
      String ownerId,
      ExecutionDataSetMeta dataSetMeta) {
    // Save the data set meta node
    //
    execute(
        transaction,
        CypherMergeBuilder.of()
            .withLabelAndKeys(
                ML_EXECUTION_DATA_SET_META,
                Map.of(
                    MP_PARENT_ID,
                    parentId,
                    MP_OWNER_ID,
                    ownerId,
                    MP_SET_KEY,
                    dataSetMeta.getSetKey()))
            .withValue(MP_NAME, dataSetMeta.getName())
            .withValue(MP_COPY_NR, dataSetMeta.getCopyNr())
            .withValue(MP_DESCRIPTION, dataSetMeta.getDescription())
            .withValue(MP_FIELD_NAME, dataSetMeta.getFieldName())
            .withValue(MP_LOG_CHANNEL_ID, dataSetMeta.getLogChannelId())
            .withValue(MP_SAMPLE_DESCRIPTION, dataSetMeta.getSampleDescription()));
  }

  @Override
  public ExecutionData getExecutionData(String parentExecutionId, String executionId)
      throws HopException {
    synchronized (this) {
      try {
        return connection.executeRead(
            transaction -> getNeo4jExecutionData(transaction, parentExecutionId, executionId));
      } catch (Exception e) {
        throw new HopException(CONST_ERROR_GETTING_EXECUTION_FROM_NEO_4_J, e);
      }
    }
  }

  private ExecutionData getNeo4jExecutionData(
      IGraphTransaction transaction, String parentExecutionId, String executionId) {
    // Find the Execution Data node information.
    //
    ExecutionDataBuilder builder =
        ExecutionDataBuilder.of().withParentId(parentExecutionId).withOwnerId(executionId);

    Map<String, Object> keyValueMap = new HashMap<>();
    keyValueMap.put(DP_PARENT_ID, parentExecutionId);
    if (StringUtils.isNotEmpty(executionId)) {
      keyValueMap.put(DP_OWNER_ID, executionId);
    }

    // Get the execution data node(s) attached for the given parent execution ID
    //
    List<Map<String, Object>> result =
        execute(
            transaction,
            CypherQueryBuilder.of()
                .withLabelAndKeys("n", DL_EXECUTION_DATA, keyValueMap)
                .withReturnValues(
                    "n", DP_EXECUTION_TYPE, DP_OWNER_ID, DP_FINISHED, DP_COLLECTION_DATE));
    boolean foundData = false;
    boolean allFinished = true;
    Map<String, Map<String, String>> dataSetErrors = new HashMap<>();
    for (Map<String, Object> dataRecord : result) {
      foundData = true;
      boolean finished = getBoolean(dataRecord, DP_FINISHED);
      if (!finished) {
        allFinished = false;
      }
      String ownerId = getString(dataRecord, DP_OWNER_ID);
      builder.withExecutionType(ExecutionType.valueOf(getString(dataRecord, DP_EXECUTION_TYPE)));
      builder.withCollectionDate(getDate(dataRecord, DP_COLLECTION_DATE));

      // See if there's any data set metadata associated with this data set .
      // Typically, this is used to describe the action metadata in a workflow.
      // The parentId would be the execution ID of a workflow.
      // The executionId would be of the action.
      //
      ExecutionDataSetMeta setMeta =
          getNeo4jExecutionDataSetMeta(transaction, parentExecutionId, ownerId);
      if (setMeta != null) {
        if (StringUtils.isNotEmpty(executionId)) {
          builder.withDataSetMeta(setMeta);
        } else {
          builder.addSetMeta(setMeta.getSetKey(), setMeta);
        }
      }

      // Now find all the associated execution data sets
      // For pipelines, the parentId would be the log channel ID of the pipeline.
      // The ownerId would be "all-transforms" (optimization to write rows in larger groups).
      //
      List<Map<String, Object>> dataSetsResults =
          execute(
              transaction,
              CypherQueryBuilder.of()
                  .withLabelAndKeys(
                      "n",
                      TL_EXECUTION_DATA_SET,
                      Map.of(TP_PARENT_ID, parentExecutionId, TP_OWNER_ID, ownerId))
                  .withReturnValues("n", TP_SET_KEY, TP_ROW_META_JSON));
      for (Map<String, Object> record : dataSetsResults) {
        String setKey = getString(record, TP_SET_KEY);
        String rowMetaJson = getString(record, TP_ROW_META_JSON);
        IRowMeta rowMeta;
        if (StringUtils.isEmpty(rowMetaJson)) {
          rowMeta = new RowMeta();
        } else {
          rowMeta = JsonRowMeta.fromJson(rowMetaJson);
        }
        if (!rowMeta.isEmpty()) {
          ExecutionDataSetMeta dataSetMeta =
              getNeo4jExecutionDataSetMeta(transaction, parentExecutionId, ownerId, setKey);
          if (dataSetMeta != null) {
            builder.addSetMeta(setKey, dataSetMeta);

            // Load the rows for the set straight from the row nodes.  The row metadata is already
            // known.
            //
            List<String> fieldNames = new ArrayList<>();
            Map<String, String> fieldMap = new HashMap<>();
            for (int v = 0; v < rowMeta.size(); v++) {
              String fieldName = "field" + v;
              fieldNames.add(fieldName);
              fieldMap.put(fieldName, rowMeta.getValueMeta(v).getName());
            }
            List<Map<String, Object>> rowsResult =
                execute(
                    transaction,
                    CypherQueryBuilder.of()
                        .withLabelAndKeys(
                            "n",
                            OL_EXECUTION_DATA_SET_ROW,
                            Map.of(
                                OP_PARENT_ID,
                                parentExecutionId,
                                OP_OWNER_ID,
                                ownerId,
                                OP_SET_KEY,
                                setKey))
                        .withReturnValues("n", fieldNames.toArray(new String[0]))
                        .withOrderBy("n", OP_ROW_NR, true));
            RowBuffer rowBuffer = new RowBuffer(rowMeta);
            for (Map<String, Object> rowsRecord : rowsResult) {
              Object[] row = new Object[rowMeta.size()];
              for (int v = 0; v < rowMeta.size(); v++) {
                IValueMeta valueMeta = rowMeta.getValueMeta(v);
                Object value = rowsRecord.get("n.field" + v);
                try {
                  row[v] = extractHopValue(valueMeta, value);
                } catch (Exception exception) {
                  // This is usually a data conversion error because the value data type
                  // doesn't correspond to what is described in the metadata.
                  // We keep track of the
                  //
                  Map<String, String> errorsSet =
                      dataSetErrors.computeIfAbsent(setKey, f -> new HashMap<>());
                  errorsSet.put(valueMeta.getName(), Const.getSimpleStackTrace(exception));
                }
              }
              rowBuffer.addRow(row);
            }
            // Store the row buffer
            //
            builder.addDataSet(setKey, rowBuffer);
            builder.withDataSetErrors(dataSetErrors);
          }
        }
      }
    }

    builder.withFinished(allFinished);

    if (!foundData) {
      return null;
    }
    return builder.build();
  }

  /**
   * A row value as stored by the graph database, converted to the Hop type. Binary values are bytes
   * on Neo4j and Memgraph and Base64 strings on FalkorDB and Apache AGE.
   */
  static Object extractHopValue(IValueMeta valueMeta, Object value) {
    if (value == null) {
      return null;
    }
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_STRING -> value.toString();
      case IValueMeta.TYPE_INTEGER ->
          value instanceof Number number ? number.longValue() : Long.valueOf(value.toString());
      case IValueMeta.TYPE_DATE -> dateValue(value);
      case IValueMeta.TYPE_BOOLEAN ->
          value instanceof Boolean bool ? bool : Boolean.valueOf(value.toString());
      case IValueMeta.TYPE_NUMBER ->
          value instanceof Number number ? number.doubleValue() : Double.valueOf(value.toString());
      case IValueMeta.TYPE_BIGNUMBER -> new BigDecimal(value.toString());
      case IValueMeta.TYPE_TIMESTAMP -> {
        try {
          yield Timestamp.valueOf(value.toString());
        } catch (Exception pe) {
          yield pe.getMessage();
        }
      }
      case IValueMeta.TYPE_JSON -> {
        // We get the String version
        // Convert to type JsonNode
        //
        //noinspection CatchMayIgnoreException
        try {
          yield ((ValueMetaJson) valueMeta).convertStringToJson(value.toString());
        } catch (Exception e) {
          yield e.getMessage();
        }
      }
      case IValueMeta.TYPE_AVRO -> {
        try {
          yield ValueMetaAvroRecord.decodeRecord(toBytes(value));
        } catch (Exception e) {
          throw new HopRuntimeException(
              "Unable to read Avro value '" + valueMeta.getName() + "'", e);
        }
      }
      case IValueMeta.TYPE_BINARY -> toBytes(value);
      default ->
      // Convert from String
      //
      {
        try {
          yield valueMeta.convertBinaryStringToNativeType(
              value.toString().getBytes(StandardCharsets.UTF_8));
        } catch (HopException ve) {
          yield null;
        }
      }
    };
  }

  private static byte[] toBytes(Object value) {
    if (value instanceof byte[] bytes) {
      return bytes;
    }
    return Base64.getDecoder().decode(value.toString());
  }

  private ExecutionDataSetMeta getNeo4jExecutionDataSetMeta(
      IGraphTransaction transaction, String parentExecutionId, String ownerId) {
    // If there is a direct relationship between Data and DataSetMeta we can
    // follow that relationship and get the metadata from the result.
    // There should always just be one node found.  There's no need to include the set key to do
    // this
    // as there is no data set associated with this information.
    //
    List<Map<String, Object>> result =
        execute(
            transaction,
            CypherQueryBuilder.of()
                .withLabelAndKeys(
                    "d",
                    DL_EXECUTION_DATA,
                    Map.of(MP_PARENT_ID, parentExecutionId, MP_OWNER_ID, ownerId))
                .withMatch(
                    "n",
                    ML_EXECUTION_DATA_SET_META,
                    Map.of(
                        MP_PARENT_ID, parentExecutionId, MP_OWNER_ID, ownerId, MP_SET_KEY, ownerId))
                .withRelationship("d", "n", R_HAS_METADATA)
                .withReturnValues(
                    "n",
                    MP_SET_KEY,
                    MP_NAME,
                    MP_COPY_NR,
                    MP_DESCRIPTION,
                    MP_FIELD_NAME,
                    MP_LOG_CHANNEL_ID,
                    MP_SAMPLE_DESCRIPTION));

    if (!result.isEmpty()) {
      return extractDataSetMeta(result.get(0));
    } else {
      return null;
    }
  }

  /**
   * Here we load the description of a particular data set and we have a set key for it.
   *
   * @param transaction
   * @param parentExecutionId
   * @param ownerId
   * @param setKey
   * @return
   */
  private ExecutionDataSetMeta getNeo4jExecutionDataSetMeta(
      IGraphTransaction transaction, String parentExecutionId, String ownerId, String setKey) {
    // If there is a direct relationship between Data and DataSetMeta we can
    // follow that relationship and get the metadata from the result.
    // There should always just be one node found.  There's no need to include the set key to do
    // this
    // as there is no data set associated with this information.
    //
    List<Map<String, Object>> result =
        execute(
            transaction,
            CypherQueryBuilder.of()
                .withLabelAndKeys(
                    "n",
                    ML_EXECUTION_DATA_SET_META,
                    Map.of(
                        MP_PARENT_ID, parentExecutionId, MP_OWNER_ID, ownerId, MP_SET_KEY, setKey))
                .withReturnValues(
                    "n",
                    MP_SET_KEY,
                    MP_NAME,
                    MP_COPY_NR,
                    MP_DESCRIPTION,
                    MP_FIELD_NAME,
                    MP_LOG_CHANNEL_ID,
                    MP_SAMPLE_DESCRIPTION));

    if (!result.isEmpty()) {
      return extractDataSetMeta(result.get(0));
    } else {
      return null;
    }
  }

  private ExecutionDataSetMeta extractDataSetMeta(Map<String, Object> record) {
    ExecutionDataSetMeta setMeta = new ExecutionDataSetMeta();
    setMeta.setSetKey(getString(record, MP_SET_KEY));
    setMeta.setName(getString(record, MP_NAME));
    setMeta.setCopyNr(getString(record, MP_COPY_NR));
    setMeta.setLogChannelId(getString(record, MP_LOG_CHANNEL_ID));
    setMeta.setDescription(getString(record, MP_DESCRIPTION));
    setMeta.setSampleDescription(getString(record, MP_SAMPLE_DESCRIPTION));
    setMeta.setFieldName(getString(record, MP_FIELD_NAME));
    return setMeta;
  }

  @Override
  public Execution findLastExecution(ExecutionType executionType, String name) throws HopException {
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
  public List<String> findChildIds(ExecutionType parentExecutionType, String parentExecutionId)
      throws HopException {
    try {
      ExecutionState state = getExecutionState(parentExecutionId);
      if (state != null) {
        return state.getChildIds();
      }
      return Collections.emptyList();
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
  public String findParentId(String childId) throws HopException {
    try {
      Execution child = getExecution(childId);
      if (child != null) {
        return child.getParentId();
      }
      return null;
    } catch (Exception e) {
      throw new HopException("Error finding parent execution for child ID " + childId, e);
    }
  }

  private List<Map<String, Object>> execute(IGraphTransaction transaction, ICypherBuilder builder) {
    return run(transaction, builder.cypher(), builder.parameters());
  }

  /** Run a statement, the result rows as maps. Errors are runtime exceptions in the callbacks. */
  private List<Map<String, Object>> run(
      IGraphTransaction transaction, String cypher, Map<String, Object> parameters) {
    try {
      return transaction.execute(cypher, parameters);
    } catch (HopException e) {
      throw new HopRuntimeException("Error executing statement: " + cypher, e);
    }
  }

  private Date getDate(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    Date date = toDate(value);
    if (date == null && value != null && !value.toString().isBlank() && log != null) {
      log.logError("Unable to parse execution " + key + " '" + value + "' (left empty)");
    }
    return date;
  }

  /**
   * A date and time as the graph databases return them: a {@link LocalDateTime} from Neo4j and
   * Memgraph, an ISO-8601 string from FalkorDB and Apache AGE, or the {@code yyyy/MM/dd'T'HH:mm:ss}
   * string Neo4j logging stores. A value that is not a date is null, so one bad property does not
   * fail the read of every execution (issue #9039).
   */
  public static Date toDate(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Date date) {
      return date;
    }
    if (value instanceof LocalDateTime localDateTime) {
      return LoggingCore.toDate(localDateTime);
    }
    if (value instanceof ZonedDateTime zonedDateTime) {
      return Date.from(zonedDateTime.toInstant());
    }
    if (value instanceof OffsetDateTime offsetDateTime) {
      return Date.from(offsetDateTime.toInstant());
    }
    if (value instanceof LocalDate localDate) {
      return LoggingCore.toDate(localDate.atStartOfDay());
    }
    return LoggingCore.parseDate(value.toString());
  }

  /**
   * A sampled date. An unparsable value is reported on that cell, unlike {@link #toDate}, which
   * leaves an execution date empty so the execution can still be listed.
   */
  private static Date dateValue(Object value) {
    Date date = toDate(value);
    if (date == null && value != null && !value.toString().isBlank()) {
      throw new HopRuntimeException("Unable to parse date value '" + value + "'");
    }
    return date;
  }

  static String failureToJson(ExecutionFailure failure) {
    if (failure == null) {
      return null;
    }
    try {
      return HopJson.newMapper().writeValueAsString(failure);
    } catch (Exception e) {
      // The state matters more than the details of its failure
      return null;
    }
  }

  static ExecutionFailure failureFromJson(String json) {
    if (StringUtils.isEmpty(json)) {
      return null;
    }
    try {
      return HopJson.newMapper().readValue(json, ExecutionFailure.class);
    } catch (Exception e) {
      return null;
    }
  }

  private String getString(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    return value == null ? null : value.toString();
  }

  private boolean getBoolean(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    if (value == null) {
      return false;
    }
    return value instanceof Boolean bool ? bool : Boolean.parseBoolean(value.toString());
  }

  private Long getLong(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    if (value == null) {
      return null;
    }
    return value instanceof Number number ? number.longValue() : Long.valueOf(value.toString());
  }

  private List<String> getList(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    if (value == null) {
      return null;
    }
    List<String> list = new ArrayList<>();
    if (value instanceof Iterable<?> iterable) {
      iterable.forEach(element -> list.add(element == null ? null : element.toString()));
    } else {
      list.add(value.toString());
    }
    return list;
  }

  private Map<String, String> getMap(Map<String, Object> record, String key) {
    Object value = record.get("n." + key);
    if (value == null) {
      return null;
    }
    // We get a JSON String as a result
    //
    String jsonString = value.toString();

    // Convert this to a Map<String,String>
    //
    ObjectMapper objectMapper = HopJson.newMapper();
    TypeReference<HashMap<String, String>> typeRef = new TypeReference<>() {};

    try {
      return objectMapper.readValue(jsonString, typeRef);
    } catch (JsonProcessingException e) {
      throw new HopRuntimeException(
          "Error reading converting JSON String to a Map: " + jsonString, e);
    }
  }

  /**
   * Gets pluginId
   *
   * @return value of pluginId
   */
  @Override
  public String getPluginId() {
    return pluginId;
  }

  /**
   * Sets pluginId
   *
   * @param pluginId value of pluginId
   */
  @Override
  public void setPluginId(String pluginId) {
    this.pluginId = pluginId;
  }

  /**
   * Gets pluginName
   *
   * @return value of pluginName
   */
  @Override
  public String getPluginName() {
    return pluginName;
  }

  /**
   * Sets pluginName
   *
   * @param pluginName value of pluginName
   */
  @Override
  public void setPluginName(String pluginName) {
    this.pluginName = pluginName;
  }

  /**
   * Gets connectionName
   *
   * @return value of connectionName
   */
  public String getConnectionName() {
    return connectionName;
  }

  /**
   * Sets connectionName
   *
   * @param connectionName value of connectionName
   */
  public void setConnectionName(String connectionName) {
    this.connectionName = connectionName;
  }

  /** The open connection to the graph database, null before initialize() and after close(). */
  public IGraphConnection getConnection() {
    return connection;
  }
}
