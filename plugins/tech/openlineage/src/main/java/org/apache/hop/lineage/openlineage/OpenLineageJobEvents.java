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

package org.apache.hop.lineage.openlineage;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.Job;
import io.openlineage.client.OpenLineage.JobEvent;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineage.RunEvent;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.lineage.spi.LineageSinkHealth;

/**
 * Sends what pipelines and workflows are, published without running them, as OpenLineage job
 * events: a job with the datasets it reads and writes, and no run. The run events the mapper makes
 * of a definition have a made-up run, which a collector would show as a run that never happened.
 *
 * <p>The events go out while they are handed over, one at a time, without the sink's queue or
 * spool: a publication waits for them anyway, and a failure is reported in its result rather than
 * kept for later.
 */
final class OpenLineageJobEvents {

  private final OpenLineageEmitter emitter;
  private final ILogChannel log;
  private final AtomicLong sent = new AtomicLong();
  private final AtomicLong failed = new AtomicLong();
  private final AtomicLong rejected = new AtomicLong();
  private final AtomicLong dropped = new AtomicLong();
  private volatile long lastSentMillis;
  private volatile long lastErrorMillis;
  private volatile String lastError;

  OpenLineageJobEvents(OpenLineageEmitter emitter, ILogChannel log) {
    this.emitter = emitter;
    this.log = log;
  }

  /**
   * One job event per job of the run events, in the order the jobs first appear: the job as its
   * last event describes it, and every dataset any of its events reads or writes, once.
   */
  static List<JobEvent> of(List<RunEvent> runEvents) {
    Map<String, JobDefinition> jobs = new LinkedHashMap<>();
    for (RunEvent event : runEvents) {
      Job job = event.getJob();
      if (job == null) {
        continue;
      }
      JobDefinition definition =
          jobs.computeIfAbsent(
              job.getNamespace() + '\0' + job.getName(), key -> new JobDefinition());
      definition.add(event);
    }
    List<JobEvent> jobEvents = new ArrayList<>(jobs.size());
    for (JobDefinition definition : jobs.values()) {
      jobEvents.add(definition.toJobEvent());
    }
    return jobEvents;
  }

  /** Sends the job events of these run events. */
  void send(List<RunEvent> runEvents) {
    for (JobEvent event : of(runEvents)) {
      OpenLineageEmitter.Result result = emitter.emitJob(event);
      switch (result) {
        case SENT -> {
          sent.incrementAndGet();
          lastSentMillis = System.currentTimeMillis();
        }
        case REJECTED -> {
          rejected.incrementAndGet();
          failedNow();
        }
        case RETRY -> {
          // Not kept for a later try: the publication reports it as not delivered
          dropped.incrementAndGet();
          failedNow();
        }
      }
    }
  }

  private void failedNow() {
    failed.incrementAndGet();
    lastErrorMillis = System.currentTimeMillis();
    lastError = emitter.lastError();
  }

  LineageSinkHealth health() {
    return new LineageSinkHealth(
        sent.get(),
        failed.get(),
        rejected.get(),
        dropped.get(),
        0,
        -1,
        lastSentMillis,
        lastErrorMillis,
        lastError);
  }

  void close() {
    emitter.close();
    log.logDetailed(
        "OpenLineage job events: sent="
            + sent.get()
            + ", refused="
            + rejected.get()
            + ", not delivered="
            + dropped.get());
  }

  /** What the run events of one job say it is, reads and writes. */
  private static final class JobDefinition {
    private OpenLineage openLineage;
    private Job job;
    private ZonedDateTime eventTime;
    private final Map<String, InputDataset> inputs = new LinkedHashMap<>();
    private final Map<String, OutputDataset> outputs = new LinkedHashMap<>();

    void add(RunEvent event) {
      openLineage = new OpenLineage(event.getProducer());
      job = event.getJob();
      eventTime = event.getEventTime();
      if (event.getInputs() != null) {
        for (InputDataset input : event.getInputs()) {
          keep(inputs, key(input.getNamespace(), input.getName()), input, InputDataset.class);
        }
      }
      if (event.getOutputs() != null) {
        for (OutputDataset output : event.getOutputs()) {
          keep(outputs, key(output.getNamespace(), output.getName()), output, OutputDataset.class);
        }
      }
    }

    /** A dataset several events describe keeps the facets of all of them. */
    private static <T> void keep(Map<String, T> datasets, String key, T dataset, Class<T> type) {
      datasets.merge(
          key, dataset, (earlier, later) -> OpenLineageDatasets.merge(earlier, later, type));
    }

    private static String key(String namespace, String name) {
      return namespace + '\0' + name;
    }

    JobEvent toJobEvent() {
      return openLineage
          .newJobEventBuilder()
          .eventTime(eventTime)
          .job(job)
          .inputs(new ArrayList<>(inputs.values()))
          .outputs(new ArrayList<>(outputs.values()))
          .build();
    }
  }
}
