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

package org.apache.hop.execution;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;

public record DefaultExecutionSelector(
    boolean isSelectingParents,
    boolean isSelectingFailed,
    boolean isSelectingRunning,
    boolean isSelectingFinished,
    boolean isSelectingWorkflows,
    boolean isSelectingPipelines,
    String filterText,
    LastPeriod startDateFilter,
    int limit)
    implements IExecutionSelector {
  /** The IDs read per listed execution when the filters are applied after reading. */
  private static final int SCAN_FACTOR = 10;

  /** Thread safe: Hop Web filters the executions of several sessions at once. */
  public static final DateTimeFormatter START_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm");

  public DefaultExecutionSelector {
    if (limit <= 0) {
      limit = DEFAULT_LIMIT;
    }
  }

  public DefaultExecutionSelector(
      boolean isSelectingParents,
      boolean isSelectingFailed,
      boolean isSelectingRunning,
      boolean isSelectingFinished,
      boolean isSelectingWorkflows,
      boolean isSelectingPipelines,
      String filterText,
      LastPeriod startDateFilter) {
    this(
        isSelectingParents,
        isSelectingFailed,
        isSelectingRunning,
        isSelectingFinished,
        isSelectingWorkflows,
        isSelectingPipelines,
        filterText,
        startDateFilter,
        DEFAULT_LIMIT);
  }

  /**
   * A location that searches names and IDs in its query must not do so for this text: it can also
   * match the start date as {@link #formatStartDate(Date)} shows it.
   */
  public static boolean canMatchStartDate(String filterText) {
    return filterText != null && filterText.matches("[0-9/: ]+");
  }

  /**
   * The words of a filter text, for a location that indexes the name and the ID as lower case
   * words. An execution can only match when every word is part of a word in its name, or in its ID.
   *
   * @return the lower case words, or an empty list when the location must not search for this text:
   *     it can match the start date, or its characters can split words differently in the index.
   */
  public static List<String> searchWords(String filterText) {
    if (StringUtils.isEmpty(filterText)
        || canMatchStartDate(filterText)
        || !filterText.matches("\\p{ASCII}+")) {
      return List.of();
    }
    return Arrays.stream(filterText.toLowerCase(Locale.ROOT).split("[^a-z0-9_]+"))
        .filter(StringUtils::isNotEmpty)
        .toList();
  }

  /** The start date of an execution as it is shown, and as the filter text is matched against. */
  public static String formatStartDate(Date startDate) {
    return START_DATE_FORMAT.format(startDate.toInstant().atZone(ZoneId.systemDefault()));
  }

  public boolean isSelected(Execution execution) {
    if (execution == null) {
      return false;
    }
    if (isSelectingWorkflows && !execution.getExecutionType().equals(ExecutionType.Workflow)) {
      return false;
    }
    if (isSelectingPipelines && !execution.getExecutionType().equals(ExecutionType.Pipeline)) {
      return false;
    }
    if (isSelectingByUuid()) {
      return StringUtils.isNotEmpty(execution.getId())
          && execution.getId().equalsIgnoreCase(filterText);
    }
    if (StringUtils.isNotEmpty(filterText)) {
      String name = Const.NVL(execution.getName(), "");
      String id = Const.NVL(execution.getId(), "");
      boolean match = name.toLowerCase().contains(filterText.toLowerCase());
      match = match || id.contains(filterText);
      if (execution.getExecutionStartDate() != null) {
        String startDateString = formatStartDate(execution.getExecutionStartDate());
        match = match || startDateString.contains(filterText);
      }
      if (!match) {
        return false;
      }
    }
    if (startDateFilter != null && execution.getExecutionStartDate() != null) {
      return startDateFilter.matches(execution.getExecutionStartDate());
    }
    // No start date: only accept when there is no time-window constraint (NONE/null).
    return startDateFilter == null || startDateFilter == LastPeriod.NONE;
  }

  public boolean isSelected(ExecutionState executionState) {
    // An exact execution-ID match (a UUID) overrides every state-based filter.
    // The selection was already decided in isSelected(Execution).
    //
    if (isSelectingByUuid()) {
      return true;
    }
    if (executionState == null) {
      // Without a state we can't evaluate the state-based filters below.
      return false;
    }
    if (isSelectingParents && StringUtils.isNotEmpty(executionState.getParentId())) {
      return false;
    }
    if (isSelectingFailed && !executionState.isFailed()) {
      return false;
    }
    if (isSelectingFinished
        && !executionState.getStatusDescription().toLowerCase().startsWith("finished")) {
      return false;
    }
    return !isSelectingRunning
        || executionState.getStatusDescription().toLowerCase().startsWith("running");
  }

  /**
   * This is a default implementation to make all implementations work.
   *
   * @param location The location to load from
   * @param selector The selector to use
   * @return The list of selected execution IDs.
   * @throws HopException In case something went wrong.
   */
  public static List<String> findExecutionIDs(
      IExecutionInfoLocation location, IExecutionSelector selector) throws HopException {

    return listNewestExecutions(location, selector).executions().stream()
        .map(listed -> listed.execution().getId())
        .toList();
  }

  /**
   * The list for a location that can't filter in a query: read the newest executions and keep the
   * selected ones, up to the limit of the selector.
   */
  public static ExecutionListing listNewestExecutions(
      IExecutionInfoLocation location, IExecutionSelector selector) throws HopException {
    IExecutionSelector active = selector == null ? IExecutionSelector.ALL : selector;
    int scanLimit = active.limit() * SCAN_FACTOR;
    List<String> ids = location.getExecutionIds(false, scanLimit);
    List<ListedExecution> listed = new ArrayList<>();
    for (String id : ids) {
      Execution execution = location.getExecution(id);
      if (execution == null || !active.isSelected(execution)) {
        continue;
      }
      ExecutionState state = location.getExecutionState(id);
      if (!active.isSelected(state)) {
        continue;
      }
      if (listed.size() == active.limit()) {
        return new ExecutionListing(listed, true);
      }
      listed.add(new ListedExecution(execution, state));
    }
    return new ExecutionListing(listed, ids.size() >= scanLimit);
  }

  @Override
  public boolean isSelectingByUuid() {
    if (StringUtils.isEmpty(filterText)) {
      return false;
    }
    try {
      UUID.fromString(filterText);
      return true;
    } catch (Exception e) {
      return false;
    }
  }
}
