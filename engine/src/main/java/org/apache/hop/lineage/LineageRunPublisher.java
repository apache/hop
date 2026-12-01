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

package org.apache.hop.lineage;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageSinkTarget;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.spi.ILineageSink;
import org.apache.hop.lineage.spi.LineageSinkHealth;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * Publishes the runs an execution information location recorded to a lineage sink, as {@link
 * LineageExecutionEvents} describes them: what ran when, how it ended, and the datasets it read and
 * wrote. For runs that had no lineage sink while they ran, or to send past runs to a sink that was
 * added since. A run keeps the id it ran with, so publishing a run again, or one that was reported
 * while it ran, describes the same run.
 */
public class LineageRunPublisher {

  /**
   * What a publication did.
   *
   * @param pipelines the pipeline runs published, not counting the runs they started
   * @param workflows the workflow runs published, not counting the runs they started
   * @param running the runs left out because they had not ended
   * @param unreadable the runs that could not be read, and were skipped
   * @param health how the delivery went, or null when the sink doesn't keep count
   */
  public record Result(
      int pipelines,
      int workflows,
      int running,
      List<String> unreadable,
      LineageSinkHealth health) {

    /** Whether every run was read and the sink delivered all of it, as far as it says. */
    public boolean isSuccess() {
      return unreadable.isEmpty() && LineagePublisher.delivered(health);
    }
  }

  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final ILogChannel log;

  public LineageRunPublisher(
      IVariables variables, IHopMetadataProvider metadataProvider, ILogChannel log) {
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.log = log;
  }

  /**
   * Publishes the runs that ended within {@code period}, with the runs they started.
   *
   * @param locationName the execution information location, variables allowed
   * @param sinkName the lineage sink, variables allowed
   * @param period how far back to look; {@link LastPeriod#NONE} for every run the location has
   * @param nameFilter only the pipelines and workflows whose name contains this, ignoring case;
   *     empty for all of them. Variables allowed.
   * @throws HopException when the location or the sink can't be used
   */
  public Result publish(String locationName, String sinkName, LastPeriod period, String nameFilter)
      throws HopException {
    IExecutionInfoLocation location = openLocation(locationName);
    try {
      ILineageSink sink =
          startSink(new LineagePublisher(variables, metadataProvider, log).load(sinkName));
      try {
        Result published = publish(location, sink, period, variables.resolve(nameFilter));
        LineagePublisher.deliver(sink, LineagePublisher.DELIVERY_TIMEOUT_MS);
        return new Result(
            published.pipelines(),
            published.workflows(),
            published.running(),
            published.unreadable(),
            sink.health());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopException("Publishing the runs was interrupted", e);
      } finally {
        try {
          sink.shutdown();
        } catch (Exception e) {
          log.logError("Unable to stop the lineage sink: " + e.getMessage());
        }
      }
    } finally {
      location.close();
    }
  }

  /**
   * Hands the events of the selected runs to {@code sink}, without waiting for their delivery. A
   * run that can't be read is skipped and named in the result.
   *
   * <p>A run is selected when it ended within the period, so a run that started before the period
   * is published by the first publication after it ended. A run that matches the name filter is
   * published with the run that started it when that run matches too, and on its own otherwise.
   *
   * @return what was handed over; without health
   */
  public Result publish(
      IExecutionInfoLocation location, ILineageSink sink, LastPeriod period, String nameFilter)
      throws HopException {
    int pipelines = 0;
    int workflows = 0;
    int running = 0;
    List<String> unreadable = new ArrayList<>();
    Date since = since(period);
    String filter = Utils.isEmpty(nameFilter) ? null : nameFilter.toLowerCase(Locale.ROOT);

    // With the child runs: a location leaves out the runs that have a parent, also when it did
    // not record that parent. In no order that can be relied on: no list is sorted on the end.
    for (String id : location.getExecutionIds(true, 0)) {
      try {
        Execution execution = location.getExecution(id);
        if (execution == null
            || (execution.getExecutionType() != ExecutionType.Pipeline
                && execution.getExecutionType() != ExecutionType.Workflow)) {
          continue;
        }
        if (!isPublishedOnItsOwn(location, execution, filter)) {
          continue;
        }
        ExecutionState state = location.getExecutionState(id, false);
        Date end = state == null ? null : state.getExecutionEndDate();
        if (end == null) {
          // Still running, or it stopped without an end. Counted while it is recent: a run
          // that Hop never saw end (Hop was stopped) would be counted forever otherwise.
          if (isRecent(execution, state, since)) {
            running++;
          }
          continue;
        }
        if (since != null && end.before(since)) {
          continue;
        }
        List<LineageEvent> events = LineageExecutionEvents.of(location, execution, variables, log);
        sink.accept(events);
        if (execution.getExecutionType() == ExecutionType.Pipeline) {
          pipelines++;
        } else {
          workflows++;
        }
        log.logDetailed("Published run " + id + " of " + execution.getName());
      } catch (Exception e) {
        unreadable.add(id);
        log.logError("Unable to publish run " + id + ", it is skipped: " + e.getMessage());
      }
    }
    return new Result(pipelines, workflows, running, unreadable, null);
  }

  /**
   * Whether a run is published as a run of its own, and not as part of a run that started it. It is
   * when its name matches and none of the runs above it the location recorded is published: a run
   * that is in the location and matches the filter. Without a filter, that is when the run that
   * started it is not in the location, such as a pipeline a workflow without the location started.
   */
  private static boolean isPublishedOnItsOwn(
      IExecutionInfoLocation location, Execution execution, String filter) throws HopException {
    if (!matches(execution, filter)) {
      return false;
    }
    Set<String> seen = new HashSet<>();
    seen.add(execution.getId());
    String parentId = execution.getParentId();
    while (!Utils.isEmpty(parentId) && seen.add(parentId)) {
      Execution parent = location.getExecution(parentId);
      if (parent == null) {
        return true;
      }
      if (matches(parent, filter)) {
        return false;
      }
      parentId = parent.getParentId();
    }
    return true;
  }

  private static boolean matches(Execution execution, String filter) {
    return filter == null
        || (execution.getName() != null
            && execution.getName().toLowerCase(Locale.ROOT).contains(filter));
  }

  /** Whether a run that has no end was started or updated within the period. */
  private static boolean isRecent(Execution execution, ExecutionState state, Date since) {
    if (since == null) {
      return true;
    }
    Date start = execution.getExecutionStartDate();
    Date update = state == null ? null : state.getUpdateTime();
    return (start != null && !start.before(since)) || (update != null && !update.before(since));
  }

  /** The execution information location of that name, initialized. */
  public IExecutionInfoLocation openLocation(String locationName) throws HopException {
    String name = variables.resolve(locationName);
    if (Utils.isEmpty(name)) {
      throw new HopException("Name the execution information location to read the runs from");
    }
    ExecutionInfoLocation location =
        metadataProvider.getSerializer(ExecutionInfoLocation.class).load(name);
    if (location == null || location.getExecutionInfoLocation() == null) {
      throw new HopException("Execution information location '" + name + "' does not exist");
    }
    IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();
    iLocation.initialize(variables, metadataProvider);
    return iLocation;
  }

  /** A sink of its own for a publication of runs, started with the settings of a lineage sink. */
  public ILineageSink startSink(LineageSink lineageSink) throws HopException {
    LineageSinkTarget target = lineageSink.toTarget(variables, metadataProvider);
    ILineageSink sink = LineageHub.loadSink(target);
    Variables settings = new Variables();
    target.settings().forEach(settings::setVariable);
    try {
      sink.init(settings, log);
    } catch (Exception e) {
      // A sink can start a sender or a spool before it finds a setting it can't use
      try {
        sink.shutdown();
      } catch (Exception shutdown) {
        e.addSuppressed(shutdown);
      }
      throw e;
    }
    return sink;
  }

  /** One line on what was published, and what went wrong. */
  public static String describe(Result result, String target) {
    StringBuilder line =
        new StringBuilder("Published ")
            .append(result.pipelines())
            .append(" pipeline run(s) and ")
            .append(result.workflows())
            .append(" workflow run(s) to ")
            .append(target);
    LineageSinkHealth health = result.health();
    if (health != null) {
      line.append(": ")
          .append(health.sent())
          .append(" event(s) accepted, ")
          .append(health.rejected())
          .append(" refused, ")
          .append(health.waiting() + health.dropped())
          .append(" not delivered");
      if (health.lastError() != null) {
        line.append(". Last error: ").append(health.lastError());
      }
    }
    if (result.running() > 0) {
      line.append(". Left out, not ended: ").append(result.running());
    }
    if (!result.unreadable().isEmpty()) {
      line.append(". Not published: ").append(String.join(", ", result.unreadable()));
    }
    return line.toString();
  }

  /** The start of a period, or null for all time. */
  static Date since(LastPeriod period) {
    if (period == null || period == LastPeriod.NONE) {
      return null;
    }
    return Date.from(period.calculateStartDate().atZone(ZoneId.systemDefault()).toInstant());
  }
}
