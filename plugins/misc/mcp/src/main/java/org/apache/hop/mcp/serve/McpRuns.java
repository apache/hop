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

package org.apache.hop.mcp.serve;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;

/**
 * The pipelines and workflows that run on this server. Each has an owner, who alone can stop it:
 * over HTTP the caller that started it, over STDIO the one client (owner {@code null}). One that
 * has ended is forgotten, as its execution information location tells how it went.
 *
 * <p>An owner has no more than {@link #MAX_RUNNING} of them at the same time, and the server no
 * more than {@link #MAX_TOTAL}. They are stopped when the server ends.
 */
final class McpRuns implements AutoCloseable {
  static final int MAX_RUNNING = 4;
  static final int MAX_TOTAL = 16;

  /** How long the end of the server waits for what it stopped. */
  static final Duration CLOSE_WAIT = Duration.ofSeconds(10);

  private static final long CHECK_MILLIS = 20;

  private final ILogChannel log;
  private final Duration closeWait;
  private final List<Run> runs = new ArrayList<>();
  private boolean closed;

  McpRuns(ILogChannel log) {
    this(log, CLOSE_WAIT);
  }

  McpRuns(ILogChannel log, Duration closeWait) {
    this.log = log;
    this.closeWait = closeWait;
  }

  /** A pipeline or workflow that is ready to run, once. */
  interface Engine {
    /** What it is recorded as, or null as long as it has no id: it gets one when it starts. */
    String id();

    /** Run it, and return when it has ended. */
    void run() throws HopException;

    /** Whether it got going, so that its execution information location knows it. */
    boolean isRecorded();

    /** Stop it, also when it is still starting. */
    void stop();
  }

  /**
   * Run a pipeline or workflow in a thread of its own.
   *
   * @param owner who starts it, or null for the one client over STDIO
   * @param what what it is, for the log
   */
  Run start(String owner, String what, Engine engine) throws HopException {
    Run run = new Run(owner, what, engine);
    synchronized (runs) {
      if (closed) {
        throw new HopException("Nothing was started: this server is ending");
      }
      List<String> own =
          runs.stream()
              .filter(other -> Objects.equals(owner, other.owner))
              .map(other -> String.valueOf(other.id()))
              .toList();
      if (own.size() >= MAX_RUNNING) {
        throw new IllegalArgumentException(
            "Nothing was started: you have "
                + own.size()
                + " executions running, the most you can have. Stop one, or wait until one has"
                + " ended: "
                + String.join(", ", own));
      }
      if (runs.size() >= MAX_TOTAL) {
        throw new IllegalArgumentException(
            "Nothing was started: this server runs "
                + runs.size()
                + " executions, the most it can. Try again later");
      }
      runs.add(run);
    }
    Thread thread = new Thread(run, "mcp-run");
    thread.setDaemon(true);
    thread.start();
    return run;
  }

  /** The execution with this id that the owner started and that hasn't ended, or null. */
  Run get(String owner, String id) {
    synchronized (runs) {
      return runs.stream()
          .filter(run -> Objects.equals(owner, run.owner) && id.equals(run.id()))
          .findFirst()
          .orElse(null);
    }
  }

  /** Stop everything that runs, and wait a moment for it. Nothing can be started after this. */
  @Override
  public void close() {
    List<Run> left;
    synchronized (runs) {
      closed = true;
      left = List.copyOf(runs);
    }
    left.forEach(Run::stop);
    long end = System.nanoTime() + closeWait.toNanos();
    for (Run run : left) {
      if (run.awaitEnd(Duration.ofNanos(Math.max(0, end - System.nanoTime())))) {
        log.logBasic("Stopped " + run + ", as this server ends");
      } else {
        log.logError(run + " didn't stop within " + closeWait.toSeconds() + " seconds");
      }
    }
  }

  /** One execution. */
  final class Run implements Runnable {
    private final String owner;
    private final String what;
    private final Engine engine;
    private final CountDownLatch ended = new CountDownLatch(1);

    private Run(String owner, String what, Engine engine) {
      this.owner = owner;
      this.what = what;
      this.engine = engine;
    }

    String id() {
      return engine.id();
    }

    @Override
    public void run() {
      try {
        engine.run();
      } catch (Exception | LinkageError e) {
        // Recorded with the execution as well, as far as it got
        log.logError(this + " failed", e);
      } finally {
        synchronized (runs) {
          runs.remove(this);
        }
        ended.countDown();
      }
    }

    void stop() {
      try {
        engine.stop();
      } catch (RuntimeException e) {
        log.logError("Unable to stop " + this, e);
      }
    }

    boolean hasEnded() {
      return ended.getCount() == 0;
    }

    /** Wait until it is recorded or has ended; false when it takes longer. */
    boolean awaitRecorded(Duration wait) {
      long end = System.nanoTime() + wait.toNanos();
      while (!engine.isRecorded()) {
        if (awaitEnd(Duration.ofMillis(CHECK_MILLIS))) {
          return true;
        }
        if (System.nanoTime() - end >= 0) {
          return false;
        }
      }
      return true;
    }

    /** Wait until it has ended; false when it takes longer. */
    boolean awaitEnd(Duration wait) {
      try {
        return ended.await(wait.toNanos(), TimeUnit.NANOSECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return hasEnded();
      }
    }

    /** As the log names it: by its id and its owner. */
    @Override
    public String toString() {
      return "execution " + id() + (owner == null ? "" : " of " + owner) + ", " + what;
    }
  }
}
