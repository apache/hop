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

package org.apache.hop.mcp.serve;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileNotFoundException;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.provider.UriParser;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.failure.FailureCause;
import org.apache.hop.core.failure.FailureClassifier;
import org.apache.hop.core.failure.FailureComponent;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.CredentialRedactor;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionInfoLocations;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateComponentMetrics;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.ListedExecution;
import org.apache.hop.execution.local.FileExecutionInfoLocation;
import org.apache.hop.execution.remote.RemoteExecutionInfoLocation;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * The tools that say how the pipelines and workflows of the active project ran, from what Hop
 * recorded in the execution information locations of the project: list_executions and get_execution
 * of the {@code read} scope, and get_execution_log of the {@code propose} scope. They run nothing
 * and change nothing that was recorded.
 *
 * <p>The read tools serve names, times, states and row counts, and the kind of a failure. Its
 * message and the log can quote settings and data, such as SQL or a URL. The read tools never serve
 * those, so get_execution_log is a propose tool, as get_transform and get_action are.
 */
public final class McpExecutionTools {
  public static final String LIST_EXECUTIONS = "list_executions";
  public static final String GET_EXECUTION = "get_execution";
  public static final String GET_EXECUTION_LOG = "get_execution_log";

  static final int DEFAULT_LIST_LIMIT = 50;
  static final int MAX_LIST_LIMIT = 200;
  static final int DEFAULT_LOG_LINES = 200;
  static final int MAX_LOG_LINES = 2000;

  /** The most characters of a log that one call returns. */
  static final int MAX_LOG_CHARACTERS = 100_000;

  /** The most characters of one line of a log: the rest of a longer one is cut off. */
  static final int MAX_LINE_CHARACTERS = 4_000;

  /** The most transform copies or actions of one execution that are returned. */
  static final int MAX_PARTS = 500;

  /** The most pipelines and workflows one execution started that are returned. */
  static final int MAX_STARTED = 100;

  /**
   * How much of a log is read: the most Hop reads of one. Not 0, for all of it, as some locations
   * give an empty text then.
   */
  private static final int READ_LOG_CHARACTERS = 20_000_000;

  /** How often a location is read when it can't be, as something writes to it, and how fast. */
  private static final int READ_ATTEMPTS = 5;

  private static final long READ_AGAIN_MILLIS = 100;

  /** How long an execution is looked for: its file is gone for a moment while Hop saves it. */
  private static final Duration FIND_WAIT = Duration.ofMillis(400);

  /** An id that no execution has. */
  private static final String NO_EXECUTION = "none";

  private static final String LOCATION = "location";
  private static final String ID = "id";
  private static final String NAME = "name";
  private static final String TYPE = "type";
  private static final String STATUS = "status";
  private static final String TEXT = "text";
  private static final String LIMIT = "limit";
  private static final String OFFSET = "offset";
  private static final String CHILDREN = "children";
  private static final String FAILURE = "failure";
  private static final String STARTED_AT = "startedAt";
  private static final String PARENT_ID = "parentId";
  private static final String NOTE = "note";

  private static final String FAILED = "failed";
  private static final String RUNNING = "running";
  private static final String FINISHED = "finished";

  private static final String LOCATION_DESCRIPTION =
      "The name of the execution information location; only needed when the project has more than"
          + " one";

  /** An id a location makes a file name or a query of: no path, no wildcard. */
  private static final Pattern EXECUTION_ID = Pattern.compile("[A-Za-z0-9_-]{1,100}");

  private static final String PROJECT_HOME = "${" + McpHarvester.VARIABLE_PROJECT_HOME + "}";

  /** What sets off the name of a file in an archive, such as the one a Hop server was sent. */
  private static final String IN_ARCHIVE = "!";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final McpRedactor redactor;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, whose executions aren't served;
   *     null for none
   * @param variables the variables of the active project, which the locations are opened with
   * @param metadataProvider the metadata of the active project, with its locations
   * @param redactor what keeps secrets out
   */
  public McpExecutionTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.redactor = redactor;
  }

  /** The tools of the read scope. */
  public List<SyncToolSpecification> readSpecifications(McpJsonMapper jsonMapper) {
    return List.of(
        specification(
            jsonMapper,
            LIST_EXECUTIONS,
            "List the newest executions of the pipelines and workflows of the active Hop project,"
                + " as Hop recorded them in an execution information location. Returns the id,"
                + " name, type and status of each, whether it failed, when it started and ended"
                + " (startedAt and endedAt, in UTC), how long it took, and the path of its file"
                + " when that is in the project. One that hasn't ended has secondsSinceUpdate: Hop"
                + " updates a running execution every few seconds, so one that wasn't updated for"
                + " minutes was most likely killed. What another execution started, such as the"
                + " pipelines of a workflow, is only listed with children, and has the parentId of"
                + " that execution. Ask for the children to find every failure: a pipeline can be"
                + " recorded while the workflow that started it isn't, and nothing else leads to it"
                + " then. A File location, here or behind a Remote location, lists no children, and"
                + " a note says so. 'more' says that there can be older ones.",
            """
            {"type": "object",
             "properties": {
               "location": {"type": "string", "description": "%s"},
               "type": {"type": "string", "enum": ["pipeline", "workflow"]},
               "status": {"type": "string", "enum": ["failed", "running", "finished"],
                 "description": "A failed execution can be a finished one as well"},
               "text": {"type": "string", "description": "%s"},
               "children": {"type": "boolean", "description": "%s"},
               "limit": {"type": "integer", "minimum": 1, "maximum": %d,
                 "description": "The most executions to return, %d by default"}}}
            """
                .formatted(
                    LOCATION_DESCRIPTION,
                    "Only the executions with this text in their name, ignoring case, in their id"
                        + " or in their start date, such as 2026/12/31 23:59 in the time zone of"
                        + " the server",
                    "Also list the pipelines and workflows that another execution started",
                    MAX_LIST_LIMIT,
                    DEFAULT_LIST_LIMIT),
            this::listExecutions),
        specification(
            jsonMapper,
            GET_EXECUTION,
            "Get one execution of a pipeline or workflow by id: what list_executions gives, its run"
                + " configuration and log level, and for a pipeline the metrics of each transform,"
                + " such as the rows it read and wrote, without those that are 0. One that failed"
                + " has its failure, when Hop recorded it: the category, such as CONNECTIVITY or"
                + " SCHEMA_MISMATCH, the transform or action where it started, the exception, and"
                + " the executionId of the pipeline or workflow that part is in, which can be one"
                + " this execution started. When it started in an action, what that action ran can"
                + " say more: ask for the children. The message of a failure can quote settings and"
                + " data, so only get_execution_log, a tool of the propose scope, gives it.",
            """
            {"type": "object",
             "properties": {
               "id": {"type": "string", "description": "The id of the execution"},
               "location": {"type": "string", "description": "%s"},
               "children": {"type": "boolean", "description": "%s"}},
             "required": ["id"]}
            """
                .formatted(
                    LOCATION_DESCRIPTION,
                    "Also return the actions of a workflow that ran, and the pipelines and"
                        + " workflows this execution started. Finding them can take long in a"
                        + " location with many executions."),
            this::getExecution));
  }

  /** The tool of the propose scope. */
  public SyncToolSpecification logSpecification(McpJsonMapper jsonMapper) {
    return specification(
        jsonMapper,
        GET_EXECUTION_LOG,
        "Get the log of one execution of a pipeline or workflow, and its failure as get_execution"
            + " gives it, with the message. Returns the last lines of the log, how many lines"
            + " the log has (total), how many of them come before those returned (offset) and how"
            + " many are returned (lines): give an offset to read another part. The log of a"
            + " workflow holds what the pipelines it started logged, when they ran in the same"
            + " process.",
        """
        {"type": "object",
         "properties": {
           "id": {"type": "string", "description": "The id of the execution"},
           "location": {"type": "string", "description": "%s"},
           "offset": {"type": "integer", "minimum": 0,
             "description": "Skip this many lines; left out, the last lines are returned"},
           "limit": {"type": "integer", "minimum": 1, "maximum": %d,
             "description": "The most lines to return, %d by default"}},
         "required": ["id"]}
        """
            .formatted(LOCATION_DESCRIPTION, MAX_LOG_LINES, DEFAULT_LOG_LINES),
        this::getExecutionLog);
  }

  private SyncToolSpecification specification(
      McpJsonMapper jsonMapper,
      String name,
      String description,
      String schema,
      McpTools.ToolCall call) {
    return McpTools.projectSpecification(
        jsonMapper,
        name,
        description,
        schema,
        McpTools.READ_ONLY,
        // Side by side: a location that doesn't answer, such as one on a server, holds up no other
        null,
        redactor,
        call);
  }

  Map<String, Object> listExecutions(Map<String, Object> arguments) throws HopException {
    String type =
        choice(
            arguments, TYPE, List.of(McpProposeTools.TYPE_PIPELINE, McpProposeTools.TYPE_WORKFLOW));
    String status = choice(arguments, STATUS, List.of(FAILED, RUNNING, FINISHED));
    Object text = arguments.get(TEXT);
    boolean children = McpTools.bool(arguments, CHILDREN, false);
    int limit =
        Math.clamp(McpTools.integer(arguments, LIMIT, DEFAULT_LIST_LIMIT), 1, MAX_LIST_LIMIT);
    ServedSelector selector =
        new ServedSelector(
            new DefaultExecutionSelector(
                !children,
                FAILED.equals(status),
                RUNNING.equals(status),
                FINISHED.equals(status),
                McpProposeTools.TYPE_WORKFLOW.equals(type),
                McpProposeTools.TYPE_PIPELINE.equals(type),
                text == null ? null : text.toString().trim(),
                null,
                limit));
    String locationName = locationName(arguments);
    return read(
        locationName,
        location -> {
          ExecutionListing listing = location.listNewestExecutions(selector);
          List<Map<String, Object>> executions = new ArrayList<>();
          for (ListedExecution listed : listing.executions()) {
            Execution execution = listed.execution();
            if (excludedFiles != null && StringUtils.isBlank(execution.getFilename())) {
              // The database location lists executions without their file
              execution = location.getExecution(execution.getId());
            }
            if (execution != null && isRun(execution) && isServed(execution)) {
              Map<String, Object> summary = summary(execution, listed.state());
              putText(summary, PARENT_ID, execution.getParentId());
              executions.add(summary);
            }
          }
          Map<String, Object> result = new LinkedHashMap<>();
          result.put(LOCATION, locationName);
          result.put("executions", executions);
          result.put("more", listing.more());
          if (children && canMissChildren(location, executions)) {
            result.put(
                NOTE,
                "A File location, here or behind a Remote location, doesn't list what another"
                    + " execution started: get_execution gives what a listed execution started, but"
                    + " one whose parent isn't listed can't be found");
          } else if (!children && executions.isEmpty()) {
            result.put(
                NOTE,
                "What another execution started isn't listed: set 'children' to true to look for"
                    + " that as well");
          }
          return result;
        });
  }

  /**
   * Whether a list with children has none because the location can't list them. A File location
   * only gives {@link DefaultExecutionSelector#listNewestExecutions} the executions that nothing
   * started; a Remote location gives what the one on the server does, which can be a File location.
   */
  private static boolean canMissChildren(
      IExecutionInfoLocation location, List<Map<String, Object>> executions) {
    return (location instanceof FileExecutionInfoLocation
            || location instanceof RemoteExecutionInfoLocation)
        && executions.stream().noneMatch(execution -> execution.containsKey(PARENT_ID));
  }

  Map<String, Object> getExecution(Map<String, Object> arguments) throws HopException {
    String id = executionId(arguments);
    boolean children = McpTools.bool(arguments, CHILDREN, false);
    String locationName = locationName(arguments);
    return read(
        locationName,
        location -> {
          Execution execution = servedExecution(location, locationName, id);
          ExecutionState state = location.getExecutionState(id, false);
          Map<String, Object> result = new LinkedHashMap<>();
          result.put(LOCATION, locationName);
          result.putAll(summary(execution, state));
          putText(result, "runConfiguration", execution.getRunConfigurationName());
          if (execution.getLogLevel() != null) {
            result.put("logLevel", execution.getLogLevel().getCode());
          }
          putText(result, PARENT_ID, execution.getParentId());
          if (state != null) {
            if (state.getRejectedRows() > 0) {
              result.put(ExecutionState.DETAIL_REJECTED_ROWS, state.getRejectedRows());
            }
            if (state.getFailure() != null) {
              result.put(FAILURE, failure(origin(state.getFailure())));
            }
            if (execution.getExecutionType() == ExecutionType.Pipeline) {
              List<Map<String, Object>> transforms = transforms(state);
              putList(
                  result,
                  "transforms",
                  transforms.subList(0, Math.min(MAX_PARTS, transforms.size())),
                  transforms.size());
            }
          }
          if (children) {
            putChildren(result, location, execution);
          }
          return result;
        });
  }

  Map<String, Object> getExecutionLog(Map<String, Object> arguments) throws HopException {
    String id = executionId(arguments);
    int limit = Math.clamp(McpTools.integer(arguments, LIMIT, DEFAULT_LOG_LINES), 1, MAX_LOG_LINES);
    int offset = McpTools.integer(arguments, OFFSET, -1);
    String locationName = locationName(arguments);
    return read(
        locationName,
        location -> {
          Execution execution = servedExecution(location, locationName, id);
          ExecutionState state = location.getExecutionState(id, false);
          String log =
              StringUtils.defaultString(
                  location.getExecutionStateLoggingText(id, READ_LOG_CHARACTERS));
          Map<String, Object> result = new LinkedHashMap<>();
          result.put(LOCATION, locationName);
          result.putAll(summary(execution, state));
          Set<String> secrets = secretValues();
          if (state != null && state.getFailure() != null) {
            ExecutionFailure origin = origin(state.getFailure());
            Map<String, Object> failure = failure(origin);
            putText(failure, "message", redactLog(messageOf(origin), secrets));
            result.put(FAILURE, failure);
          }
          // Redacted as a whole: a secret can be on more than one line
          putLines(result, redactLog(log, secrets).lines().toList(), offset, limit);
          if (log.length() >= READ_LOG_CHARACTERS) {
            result.put(
                NOTE,
                "Hop reads no more than the first "
                    + READ_LOG_CHARACTERS
                    + " characters of a log: the end of this one is missing");
          }
          return result;
        });
  }

  /** The execution information location to read, which has to be one of the project. */
  private String locationName(Map<String, Object> arguments) throws HopException {
    List<String> names =
        metadataProvider.getSerializer(ExecutionInfoLocation.class).listObjectNames().stream()
            .sorted()
            .toList();
    if (names.isEmpty()) {
      throw new IllegalArgumentException(
          "The project has no execution information location, so Hop doesn't record its executions:"
              + " add one to the metadata of the project and select it in the pipeline and workflow"
              + " run configurations");
    }
    Object name = arguments.get(LOCATION);
    if (name == null || StringUtils.isBlank(name.toString())) {
      if (names.size() == 1) {
        return names.get(0);
      }
      throw new IllegalArgumentException(
          "'location' is required, as the project has more than one: " + String.join(", ", names));
    }
    if (!names.contains(name.toString())) {
      throw new IllegalArgumentException(
          "There is no execution information location '"
              + name
              + "'; the project has: "
              + String.join(", ", names));
    }
    return name.toString();
  }

  private static String executionId(Map<String, Object> arguments) {
    String id = McpTools.text(arguments, ID).trim();
    if (!EXECUTION_ID.matcher(id).matches()) {
      throw new IllegalArgumentException("'" + id + "' is not the id of an execution");
    }
    return id;
  }

  /** A text argument that is one of a few, or null when it is missing. */
  private static String choice(Map<String, Object> arguments, String name, List<String> values) {
    Object value = arguments.get(name);
    if (value != null && !values.contains(value.toString())) {
      throw new IllegalArgumentException(
          "'" + name + "' has to be one of: " + String.join(", ", values));
    }
    return value == null ? null : value.toString();
  }

  /** What a tool refuses, to tell from what goes wrong in a location. */
  private static final class RefusedException extends HopException {
    RefusedException(String message) {
      super(message);
    }
  }

  /**
   * Read from a location of the project. Hop can write to it meanwhile, and a file is empty or gone
   * then for a moment: it is read again.
   *
   * <p>The settings of the location can be in what goes wrong there, such as the URL of a server,
   * so the client only gets the kind of error it was.
   */
  private <T> T read(String locationName, ExecutionInfoLocations.ILocationAction<T> action)
      throws HopException {
    for (int attempt = 1; ; attempt++) {
      try {
        return readOnce(locationName, action);
      } catch (RefusedException e) {
        throw e;
      } catch (Exception e) {
        if (attempt < READ_ATTEMPTS
            && (ExceptionUtils.indexOfType(e, JsonProcessingException.class) >= 0
                || ExceptionUtils.indexOfType(e, FileNotFoundException.class) >= 0)
            && pause()) {
          continue;
        }
        LogChannel.GENERAL.logError(
            "Unable to read execution information location '" + locationName + "'", e);
        throw new HopException(
            "Unable to read execution information location '"
                + locationName
                + "' ["
                + FailureClassifier.classify(e)
                + "]: the log of this server says why");
      }
    }
  }

  /** Wait a moment, unless the server ends. */
  private static boolean pause() {
    try {
      Thread.sleep(READ_AGAIN_MILLIS);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Read from a copy of the location: a metadata provider in memory gives every call the same one,
   * and another call would close it.
   */
  private <T> T readOnce(String locationName, ExecutionInfoLocations.ILocationAction<T> action)
      throws HopException {
    IExecutionInfoLocation location = null;
    try {
      location =
          metadataProvider
              .getSerializer(ExecutionInfoLocation.class)
              .load(locationName)
              .getExecutionInfoLocation()
              .clone();
      location.initialize(variables, metadataProvider);
      return action.apply(location);
    } finally {
      close(location, locationName);
    }
  }

  /** What was read is no less true when the location can't be closed. */
  private static void close(IExecutionInfoLocation location, String locationName) {
    try {
      if (location != null) {
        location.close();
      }
    } catch (Exception e) {
      LogChannel.GENERAL.logError(
          "Error closing execution information location '" + locationName + "'", e);
    }
  }

  /**
   * Check that a location of the project can be read. That it can be opened says little: one that
   * is on a server only connects to it when something is asked.
   *
   * @throws HopException when it can't be, with what a client may know of it
   */
  void requireLocation(String locationName) throws HopException {
    read(locationName, location -> location.getExecution(NO_EXECUTION));
  }

  /** Whether a location of the project shows an execution within this time. */
  boolean shows(String locationName, String id, Duration wait) throws HopException {
    return read(locationName, location -> find(location, id, wait) != null);
  }

  /** An execution, or null when it isn't there after this time. */
  private static Execution find(IExecutionInfoLocation location, String id, Duration wait)
      throws HopException {
    long start = System.nanoTime();
    Execution execution = location.getExecution(id);
    while (execution == null && System.nanoTime() - start < wait.toNanos() && pause()) {
      execution = location.getExecution(id);
    }
    return execution;
  }

  /** The execution of a pipeline or workflow with this id, when this server serves it. */
  private Execution servedExecution(IExecutionInfoLocation location, String locationName, String id)
      throws HopException {
    Execution execution = find(location, id, FIND_WAIT);
    // Another project is none of the caller's business, so its execution isn't there
    if (execution == null || !isRun(execution) || !isOfProject(execution)) {
      throw new RefusedException(
          "There is no execution of a pipeline or workflow with id '"
              + id
              + "' in execution information location '"
              + locationName
              + "'");
    }
    if (isExcluded(execution.getFilename())) {
      throw new RefusedException(
          "Execution '"
              + id
              + "' is of a file the MCP configuration excludes, or of one whose path in the project"
              + " isn't known");
    }
    return execution;
  }

  /** Whether it is the execution of a pipeline or workflow, not of a transform or action. */
  private static boolean isRun(Execution execution) {
    return execution.getExecutionType() == ExecutionType.Pipeline
        || execution.getExecutionType() == ExecutionType.Workflow;
  }

  private boolean isServed(Execution execution) {
    return isOfProject(execution) && !isExcluded(execution.getFilename());
  }

  /**
   * Whether an execution can be of the active project, by the rule of the locations that filter on
   * the project themselves: one that names no project can, and a project without an id isn't told
   * from the others.
   */
  private boolean isOfProject(Execution execution) {
    String projectId = variables.getVariable(Execution.VARIABLE_HOP_PROJECT_ID);
    return StringUtils.isEmpty(projectId)
        || StringUtils.isEmpty(execution.getProjectId())
        || projectId.equals(execution.getProjectId());
  }

  /**
   * Whether an execution is of a file the MCP configuration excludes, or can be: when it isn't
   * known which file of the project it ran, there is no telling.
   */
  private boolean isExcluded(String filename) {
    if (excludedFiles == null) {
      return false;
    }
    String path = projectPath(filename);
    if (path != null) {
      return McpConfiguration.isExcluded(excludedFiles, path);
    }
    if (StringUtils.isBlank(filename) || filename.contains(IN_ARCHIVE)) {
      return true;
    }
    // The project was in another folder there, such as in a container
    if (endsInExcluded(filename)) {
      return true;
    }
    try {
      return endsInExcluded(UriParser.decode(filename));
    } catch (FileSystemException e) {
      // Not a URL: it has a percent sign of its own
      return false;
    }
  }

  /**
   * Whether the end of a file name, from any of its folders on, is the path of an excluded file.
   */
  private boolean endsInExcluded(String filename) {
    String name = HopVfs.separatorsToUnix(filename);
    int start = 0;
    do {
      if (McpConfiguration.isExcluded(excludedFiles, name.substring(start))) {
        return true;
      }
      start = name.indexOf('/', start) + 1;
    } while (start > 0);
    return false;
  }

  /**
   * The path of a file relative to the project home, or null when the file isn't in there. The name
   * is only taken apart: to open it could connect to a server that whoever recorded it chose.
   */
  private String projectPath(String filename) {
    if (StringUtils.isBlank(filename)) {
      return null;
    }
    try {
      FileName home = HopVfs.getFileObject(projectHome, variables).getName();
      FileName file =
          HopVfs.getFileSystemManager(variables)
              .resolveURI(filename.replace(PROJECT_HOME, projectHome));
      return home.isDescendent(file) ? home.getRelativeName(file) : null;
    } catch (Exception e) {
      // Not the name of a file here, such as one of a file system that isn't installed
      return null;
    }
  }

  private Map<String, Object> summary(Execution execution, ExecutionState state) {
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put(ID, execution.getId());
    putText(summary, NAME, execution.getName());
    summary.put(TYPE, execution.getExecutionType().name().toLowerCase(Locale.ROOT));
    putText(summary, "path", projectPath(execution.getFilename()));
    if (state != null) {
      putText(summary, STATUS, state.getStatusDescription());
      summary.put(FAILED, state.isFailed());
    }
    Date start = execution.getExecutionStartDate();
    putDate(summary, STARTED_AT, start);
    if (state != null) {
      Date end = state.getExecutionEndDate();
      if (end != null) {
        putDate(summary, "endedAt", end);
        if (start != null) {
          summary.put("durationMs", end.getTime() - start.getTime());
        }
      } else if (state.getUpdateTime() != null) {
        summary.put(
            "secondsSinceUpdate",
            Math.max(0, (System.currentTimeMillis() - state.getUpdateTime().getTime()) / 1000));
      }
    }
    return summary;
  }

  /**
   * The failure that a failure started with, as far down as this server may tell: not in a pipeline
   * or workflow whose file is excluded.
   */
  private ExecutionFailure origin(ExecutionFailure failure) {
    ExecutionFailure origin = failure;
    // Bounded, as ExecutionFailure.getRootCause() is
    for (int depth = 0; depth < 100; depth++) {
      ExecutionFailure cause = origin.getCausedBy();
      if (cause == null || (cause.getRun() != null && isExcluded(cause.getRun().getFilename()))) {
        break;
      }
      origin = cause;
    }
    return origin;
  }

  /** What kind of failure it is and where it happened, without its message. */
  private Map<String, Object> failure(ExecutionFailure failure) {
    Map<String, Object> result = new LinkedHashMap<>();
    if (failure.getCategory() != null) {
      result.put("category", failure.getCategory().name());
    }
    if (failure.getPhase() != null) {
      result.put("phase", failure.getPhase().name());
    }
    FailureComponent component = failure.getComponent();
    if (component != null) {
      Map<String, Object> part = new LinkedHashMap<>();
      // As get_component_schema takes them
      putText(part, "kind", StringUtils.lowerCase(component.getKind(), Locale.ROOT));
      putText(part, "pluginId", component.getPluginId());
      putText(part, NAME, component.getName());
      result.put("component", part);
    }
    FailureCause cause = failure.getCause();
    if (cause != null) {
      putText(
          result,
          "exception",
          StringUtils.firstNonBlank(cause.getRootCauseClass(), cause.getExceptionClass()));
      putText(result, "sqlState", cause.getSqlState());
    }
    if (failure.getRun() != null) {
      putText(result, "executionId", failure.getRun().getExecutionId());
    }
    return result;
  }

  /** The message of a failure, with those of the errors it wraps. */
  private static String messageOf(ExecutionFailure failure) {
    FailureCause cause = failure.getCause();
    return cause == null
        ? null
        : StringUtils.strip(
            StringUtils.firstNonBlank(cause.getMessage(), cause.getRootCauseMessage()));
  }

  /** The metrics of each transform copy as Hop recorded them, without those that are 0. */
  private List<Map<String, Object>> transforms(ExecutionState state) {
    List<Map<String, Object>> transforms = new ArrayList<>();
    if (state.getMetrics() == null) {
      return transforms;
    }
    for (ExecutionStateComponentMetrics component : state.getMetrics()) {
      Map<String, Long> metrics = new TreeMap<>();
      component
          .getMetrics()
          .forEach(
              (metric, value) -> {
                if (value != null && value != 0) {
                  metrics.put(metric, value);
                }
              });
      Map<String, Object> transform = new LinkedHashMap<>();
      putText(transform, NAME, component.getComponentName());
      putText(transform, "copy", component.getComponentCopy());
      transform.put("metrics", metrics);
      transforms.add(transform);
    }
    return transforms;
  }

  /** The actions of a workflow that ran, and the pipelines and workflows an execution started. */
  private void putChildren(
      Map<String, Object> result, IExecutionInfoLocation location, Execution execution)
      throws HopException {
    List<Execution> children = new ArrayList<>(location.findExecutions(execution.getId()));
    children.sort(
        Comparator.comparing(
            Execution::getExecutionStartDate, Comparator.nullsFirst(Comparator.naturalOrder())));
    Map<String, String> names = new HashMap<>();
    List<Map<String, Object>> actions = new ArrayList<>();
    List<Execution> started = new ArrayList<>();
    for (Execution child : children) {
      if (!isRun(child)) {
        names.put(child.getId(), child.getName());
        if (child.getExecutionType() == ExecutionType.Action) {
          Map<String, Object> action = new LinkedHashMap<>();
          putText(action, NAME, child.getName());
          putDate(action, STARTED_AT, child.getExecutionStartDate());
          actions.add(action);
        }
      } else if (isServed(child)) {
        started.add(child);
      }
    }
    if (execution.getExecutionType() == ExecutionType.Workflow) {
      putList(result, "actions", newest(actions, MAX_PARTS), actions.size());
    }
    List<Map<String, Object>> served = new ArrayList<>();
    for (Execution child : newest(started, MAX_STARTED)) {
      Map<String, Object> summary =
          summary(child, location.getExecutionState(child.getId(), false));
      putText(summary, "startedBy", names.get(child.getLaunchedById()));
      served.add(summary);
    }
    putList(result, "started", served, started.size());
  }

  /** The last elements of a list in the order things happened. */
  private static <T> List<T> newest(List<T> list, int limit) {
    return list.subList(Math.max(0, list.size() - limit), list.size());
  }

  /** The elements of a list that are returned, and how many there are when that is more. */
  private static void putList(
      Map<String, Object> result, String key, List<Map<String, Object>> served, int total) {
    result.put(key, served);
    if (total > served.size()) {
      result.put(key + "Total", total);
    }
  }

  /**
   * The lines of a log from an offset, or the last ones without: as many as asked for that fit in
   * {@link #MAX_LOG_CHARACTERS}.
   */
  private static void putLines(
      Map<String, Object> result, List<String> lines, int offset, int limit) {
    boolean last = offset < 0;
    int from = last ? Math.max(0, lines.size() - limit) : Math.min(offset, lines.size());
    int to = Math.min(from + limit, lines.size());
    int characters = 0;
    List<String> served = new ArrayList<>();
    for (int i = from; i < to; i++) {
      String line = lines.get(last ? to - 1 - (i - from) : i);
      if (line.length() > MAX_LINE_CHARACTERS) {
        line = line.substring(0, MAX_LINE_CHARACTERS) + " [cut off]";
      }
      characters += line.length() + 1;
      if (characters > MAX_LOG_CHARACTERS) {
        break;
      }
      served.add(line);
    }
    result.put("total", lines.size());
    result.put(OFFSET, last ? to - served.size() : from);
    result.put("lines", served.size());
    result.put("log", String.join("\n", last ? served.reversed() : served));
  }

  /**
   * The values that no log may show: those of the variables whose names say they are credentials,
   * and of the others whose names match a redact pattern, except for flags such as {@code true}.
   */
  private Set<String> secretValues() {
    Set<String> secrets = CredentialRedactor.secretValuesOf(variables);
    for (String name : variables.getVariableNames()) {
      String value = variables.getVariable(name);
      if (value != null
          && redactor.matches(name)
          && !CredentialRedactor.isSensitiveName(name)
          && BooleanUtils.toBooleanObject(value) == null) {
        secrets.add(value);
      }
    }
    return secrets;
  }

  private String redactLog(String text, Set<String> secrets) {
    return redactor.redactXml(CredentialRedactor.redact(text, secrets));
  }

  private void putText(Map<String, Object> result, String key, String text) {
    if (StringUtils.isNotBlank(text)) {
      result.put(key, redactor.redactXml(text));
    }
  }

  private static void putDate(Map<String, Object> result, String key, Date date) {
    if (date != null) {
      result.put(key, date.toInstant().toString());
    }
  }

  /**
   * The filters of a call, without what this server doesn't serve: then the limit only counts what
   * it does. A location that lists an execution without its file is asked for the file later.
   */
  private final class ServedSelector implements IExecutionSelector {
    private final DefaultExecutionSelector filters;

    ServedSelector(DefaultExecutionSelector filters) {
      this.filters = filters;
    }

    @Override
    public boolean isSelected(Execution execution) {
      return filters.isSelected(execution)
          && isOfProject(execution)
          && (StringUtils.isBlank(execution.getFilename()) || !isExcluded(execution.getFilename()));
    }

    @Override
    public boolean isSelected(ExecutionState executionState) {
      return filters.isSelected(executionState);
    }

    @Override
    public boolean isSelectingParents() {
      return filters.isSelectingParents();
    }

    @Override
    public boolean isSelectingFailed() {
      return filters.isSelectingFailed();
    }

    @Override
    public boolean isSelectingRunning() {
      return filters.isSelectingRunning();
    }

    @Override
    public boolean isSelectingFinished() {
      return filters.isSelectingFinished();
    }

    @Override
    public boolean isSelectingPipelines() {
      return filters.isSelectingPipelines();
    }

    @Override
    public boolean isSelectingWorkflows() {
      return filters.isSelectingWorkflows();
    }

    @Override
    public boolean isSelectingByUuid() {
      return filters.isSelectingByUuid();
    }

    @Override
    public String filterText() {
      return filters.filterText();
    }

    @Override
    public LastPeriod startDateFilter() {
      return filters.startDateFilter();
    }

    @Override
    public int limit() {
      return filters.limit();
    }
  }
}
