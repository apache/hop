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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.failure.ExecutionFailure;

/**
 * Execution states are possible for pipelines and workflows but also for actions and transforms.
 */
@Getter
@Setter
public class ExecutionState {

  /**
   * The key in {@code details} of the number of rows the transforms of a pipeline sent down error
   * hops. A detail, not a field: Hop 2.20 and earlier read Elastic and OpenSearch documents with a
   * strict mapper that refuses a property it doesn't know.
   */
  public static final String DETAIL_REJECTED_ROWS = "rejectedRows";

  /**
   * The key in {@code details} that is "true" when the execution was stopped before it was done: by
   * a user, a parent or one of its own transforms or actions. The status description doesn't tell:
   * a stopped pipeline whose transforms all ended reads "Finished". A detail for the same reason as
   * {@link #DETAIL_REJECTED_ROWS}.
   */
  public static final String DETAIL_STOPPED = "stopped";

  /** The type of execution to update */
  private ExecutionType executionType;

  /**
   * The pipeline or workflow that owns this update. For an action or transform this is that
   * executor. For a pipeline or workflow started by an action or transform, this is the same owner
   * stored on {@link Execution#getParentId()}.
   */
  private String parentId;

  /** The unique ID of the executor. If this is an action or transform update, this can be null. */
  private String id;

  /** The name of the executor */
  private String name;

  /** The copy number of the transform update or null */
  private String copyNr;

  /** The log lines for this particular executor */
  private String loggingText;

  /** The last log line number to allow for incremental logging updates */
  private Integer lastLogLineNr;

  /** The metrics of components */
  private List<ExecutionStateComponentMetrics> metrics;

  /** The status description */
  private String statusDescription;

  /** The time of update */
  private Date updateTime;

  /** The list of immediate child IDs for this execution */
  private List<String> childIds;

  /** Extra details that a plugin might want to save in the state */
  private Map<String, String> details;

  /** Indicates whether the execution failed */
  private boolean failed;

  /**
   * Why the execution failed, as structured data. Null when it did not fail. Experimental.
   *
   * <p>Left out of the JSON when null: Hop 2.20 and earlier read Elastic and OpenSearch documents
   * with a strict mapper that refuses a property it doesn't know.
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private ExecutionFailure failure;

  /** If the execution finished, what was the end date? */
  private Date executionEndDate;

  /**
   * The ID of the container where we are executing in. Usually this is the Object ID found on the
   * Hop server.
   */
  private String containerId;

  public ExecutionState() {
    this.metrics = new ArrayList<>();
    this.updateTime = new Date();
    this.childIds = new ArrayList<>();
    this.details = new HashMap<>();
  }

  @JsonIgnore
  public boolean isRunning() {
    if (statusDescription == null) {
      return false;
    }
    return (statusDescription.toLowerCase().contains("running"))
        || statusDescription.toLowerCase().contains("initializing");
  }

  @JsonIgnore
  public boolean isFinished() {
    return executionEndDate != null;
  }

  /**
   * Whether the execution was stopped before it was done. States written before {@link
   * #DETAIL_STOPPED} existed only have their status description to tell.
   */
  @JsonIgnore
  public boolean isStopped() {
    if (details != null && "true".equalsIgnoreCase(details.get(DETAIL_STOPPED))) {
      return true;
    }
    return statusDescription != null
        && (statusDescription.startsWith("Stopped") || statusDescription.startsWith("Halting"));
  }

  /**
   * Whether the execution ended, did not fail and was not stopped. An execution that is still
   * running, or that never wrote its end (a killed JVM), is not a successful one, and neither is
   * one that was stopped half way: it did not do all of its work.
   */
  @JsonIgnore
  public boolean isFinishedSuccessfully() {
    return isFinished() && !failed && !isStopped();
  }

  /** The rows the transforms of a pipeline sent down error hops, 0 when none or not known. */
  @JsonIgnore
  public long getRejectedRows() {
    String rejected = details == null ? null : details.get(DETAIL_REJECTED_ROWS);
    if (rejected == null) {
      return 0;
    }
    try {
      return Math.max(0, Long.parseLong(rejected.trim()));
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  /**
   * Whether the execution finished without errors, but its transforms sent rows down error hops.
   * Its status description stays the one of a finished execution: clients that wait for it keep
   * working.
   */
  @JsonIgnore
  public boolean isFinishedWithRejectedRows() {
    return isFinished() && !failed && getRejectedRows() > 0;
  }

  /**
   * We haven't received an update in quite a while
   *
   * @return true if the state is stale
   */
  @JsonIgnore
  public boolean isStale(long loggingInterval) {
    if (isFinished()) {
      // After finishing updates are no longer received.
      return false;
    }
    if (updateTime == null) {
      // We didn't get an update yet right after starting.
      // It's too early to call it stale.
      return false;
    }
    return System.currentTimeMillis() - updateTime.getTime() > loggingInterval;
  }
}
