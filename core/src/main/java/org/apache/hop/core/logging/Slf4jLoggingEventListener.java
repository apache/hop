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

package org.apache.hop.core.logging;

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.hop.core.logging.LoggingObjectType.ACTION;
import static org.apache.hop.core.logging.LoggingObjectType.DATABASE;
import static org.apache.hop.core.logging.LoggingObjectType.PIPELINE;
import static org.apache.hop.core.logging.LoggingObjectType.TRANSFORM;
import static org.apache.hop.core.logging.LoggingObjectType.WORKFLOW;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.apache.hop.core.util.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

public class Slf4jLoggingEventListener implements IHopLoggingEventListener {

  /** MDC key holding the Hop channel id associated with the log record. */
  public static final String MDC_CHANNEL_ID = "hop.logChannelId";

  /** MDC key holding the Hop log level code associated with the log record. */
  public static final String MDC_LOG_LEVEL = "hop.logLevel";

  /** MDC key holding the (detailed) subject associated with the log record. */
  public static final String MDC_SUBJECT = "hop.subject";

  private static final CopyOnWriteArrayList<Function<String, TraceIds>> TRACE_RESOLVERS =
      new CopyOnWriteArrayList<>();

  private static final int MAX_STARTUP_EVENTS = 1024;

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private static volatile StartupBuffer startupBuffer;

  /** Defers only SLF4J output until a standalone runner has loaded its tracing plugin. */
  public static synchronized TraceRegistration bufferStandaloneStartup() {
    if (startupBuffer != null) {
      throw new IllegalStateException("Standalone logging startup is already in progress");
    }
    final var buffer = new StartupBuffer();
    startupBuffer = buffer;
    return () -> {
      try {
        buffer.flush();
      } finally {
        synchronized (Slf4jLoggingEventListener.class) {
          if (startupBuffer == buffer) {
            startupBuffer = null;
          }
        }
      }
    };
  }

  private static final class StartupBuffer {
    private final ArrayDeque<Runnable> pending = new ArrayDeque<>();
    private boolean closed;

    synchronized void accept(final Runnable emit) {
      if (closed) {
        emit.run();
      } else {
        if (pending.size() == MAX_STARTUP_EVENTS) {
          pending.removeFirst().run();
        }
        pending.addLast(emit);
      }
    }

    synchronized void flush() {
      closed = true;
      while (!pending.isEmpty()) {
        pending.removeFirst().run();
      }
    }
  }

  public record TraceIds(String traceId, String spanId) {}

  @FunctionalInterface
  public interface TraceRegistration extends AutoCloseable {
    @Override
    void close();
  }

  /** Registers a channel-based correlation provider for the lifetime of a tracing plugin. */
  public static TraceRegistration addTraceResolver(final Function<String, TraceIds> resolver) {
    final Function<String, TraceIds> registration = resolver::apply;
    TRACE_RESOLVERS.add(registration);
    return () -> TRACE_RESOLVERS.remove(registration);
  }

  private static TraceIds resolveTrace(final String channelId) {
    for (final var resolver : TRACE_RESOLVERS) {
      try {
        final var ids = resolver.apply(channelId);
        if (ids != null) {
          return ids;
        }
      } catch (RuntimeException ignored) {
        // A tracing provider must not prevent application logging.
      }
    }
    return null;
  }

  private static void setMdc(final String key, final String value) {
    if (value == null) {
      MDC.remove(key);
    } else {
      MDC.put(key, value);
    }
  }

  @VisibleForTesting
  Logger pipelineLogger = LoggerFactory.getLogger("org.apache.hop.pipeline.Pipeline");

  @SuppressWarnings("java:S9436") // a logger per category, events are routed by type
  @VisibleForTesting
  Logger workflowLogger = LoggerFactory.getLogger("org.apache.hop.workflow.Workflow");

  @SuppressWarnings("java:S9436") // a logger per category, events are routed by type
  @VisibleForTesting
  Logger hopLogger = LoggerFactory.getLogger("org.apache.hop");

  @VisibleForTesting
  Function<String, ILoggingObject> logObjProvider =
      objId -> LoggingRegistry.getInstance().getLoggingObject(objId);

  public Slf4jLoggingEventListener() {
    // Do nothing
  }

  @Override
  public void eventAdded(HopLoggingEvent event) {
    Object messageObject = event.getMessage();
    checkNotNull(messageObject, "Expected log message to be defined.");
    if (messageObject instanceof LogMessage message) {
      final var buffer = startupBuffer;
      final var throwable = message.getThrowable();
      if (buffer == null) {
        emit(message, throwable);
      } else {
        buffer.accept(() -> emit(message, throwable));
      }
    }
  }

  private void emit(final LogMessage message, final Throwable throwable) {
    ILoggingObject loggingObject = logObjProvider.apply(message.getLogChannelId());
    String subject = subjectOf(loggingObject, message);

    // Publish the Hop context as MDC so custom log4j2 appenders (agent, collector, Kafka, ...)
    // can correlate records and preserve the 7 native Hop levels regardless of how many SLF4J
    // levels the backing provider exposes.
    final var correlate = !TRACE_RESOLVERS.isEmpty();
    final var ids = correlate ? resolveTrace(message.getLogChannelId()) : null;
    final var previousTrace = MDC.get("trace_id");
    final var previousSpan = MDC.get("span_id");
    try (MDC.MDCCloseable channel = MDC.putCloseable(MDC_CHANNEL_ID, message.getLogChannelId());
        MDC.MDCCloseable level = MDC.putCloseable(MDC_LOG_LEVEL, message.getLevel().getCode());
        MDC.MDCCloseable ignored = MDC.putCloseable(MDC_SUBJECT, subject)) {
      if (correlate) {
        setMdc("trace_id", ids == null ? null : ids.traceId());
        setMdc("span_id", ids == null ? null : ids.spanId());
      }
      if (loggingObject == null) {
        // this can happen if logObject has been discarded while log events are still in flight.
        logToLogger(
            hopLogger,
            message.getLevel(),
            message.getSubject() + " " + message.getMessage(),
            throwable);
      } else if (loggingObject.getObjectType() == PIPELINE
          || loggingObject.getObjectType() == TRANSFORM
          || loggingObject.getObjectType() == DATABASE) {
        logToLogger(pipelineLogger, message.getLevel(), loggingObject, message, throwable);
      } else if (loggingObject.getObjectType() == WORKFLOW
          || loggingObject.getObjectType() == ACTION) {
        logToLogger(workflowLogger, message.getLevel(), loggingObject, message, throwable);
      } else {
        logToLogger(hopLogger, message.getLevel(), loggingObject, message, throwable);
      }
    } finally {
      if (correlate) {
        setMdc("trace_id", previousTrace);
        setMdc("span_id", previousSpan);
      }
    }
  }

  private String subjectOf(ILoggingObject loggingObject, LogMessage message) {
    if (loggingObject == null) {
      return message.getSubject();
    }
    return getDetailedSubject(loggingObject);
  }

  private void logToLogger(
      Logger logger,
      LogLevel logLevel,
      ILoggingObject loggingObject,
      LogMessage message,
      Throwable throwable) {
    logToLogger(
        logger,
        logLevel,
        "[" + getDetailedSubject(loggingObject) + "]  " + message.getMessage(),
        throwable);
  }

  private void logToLogger(Logger logger, LogLevel logLevel, String message, Throwable throwable) {
    if (throwable == null) {
      logToLogger(logger, logLevel, message);
      return;
    }

    logger.error(message, throwable);
  }

  private void logToLogger(Logger logger, LogLevel logLevel, String message) {
    switch (logLevel) {
      case NOTHING:
        break;
      case ERROR:
        logger.error(message);
        break;
      case MINIMAL:
        logger.warn(message);
        break;
      case BASIC, DETAILED:
        logger.info(message);
        break;
      case DEBUG:
        logger.debug(message);
        break;
      case ROWLEVEL:
        logger.trace(message);
        break;
      default:
        break;
    }
  }

  private String getDetailedSubject(ILoggingObject loggingObject) {
    LinkedList<String> subjects = new LinkedList<>();
    while (loggingObject != null) {
      if (loggingObject.getObjectType() == PIPELINE || loggingObject.getObjectType() == WORKFLOW) {
        String filename = loggingObject.getFilename();
        if (!Utils.isEmpty(filename)) {
          subjects.add(filename);
        }
      }
      loggingObject = loggingObject.getParent();
    }
    if (!subjects.isEmpty()) {
      return subjects.size() > 1 ? formatDetailedSubject(subjects) : subjects.get(0);
    } else {
      return "";
    }
  }

  private String formatDetailedSubject(LinkedList<String> subjects) {
    StringBuilder string = new StringBuilder();
    for (Iterator<String> it = subjects.descendingIterator(); it.hasNext(); ) {
      string.append(it.next());
      if (it.hasNext()) {
        string.append("  ");
      }
    }
    return string.toString();
  }
}
