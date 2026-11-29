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

package org.apache.hop.lineage.spi;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.metadata.ILineageSinkConfiguration;
import org.apache.hop.lineage.model.LineageEvent;

/**
 * Plugin SPI: receives batches of lineage events from {@link
 * org.apache.hop.lineage.hub.LineageHub}. Implementations must be registered with {@link
 * org.apache.hop.lineage.plugin.LineageSinkPlugin}.
 */
public interface ILineageSink {

  /**
   * Called once before the hub delivers the first batch. Implementations may no-op.
   *
   * @param variables resolved Hop variables (includes system and hop-config)
   * @param log channel for the hub; sinks may use it or create their own
   */
  default void init(IVariables variables, ILogChannel log) throws HopException {
    // default no-op
  }

  /**
   * Deliver a non-empty batch of events. Implementations should not retain references to the list
   * or events after returning.
   *
   * <p>Skip events of a {@link org.apache.hop.lineage.model.LineageEventKind} the sink does not
   * handle rather than failing: new kinds are added over time, and an exception here loses the
   * whole batch for this sink.
   */
  void accept(List<LineageEvent> events) throws HopException;

  /**
   * A new, empty configuration of this sink type, for a {@link
   * org.apache.hop.lineage.metadata.LineageSink} defined in the project's metadata. The hub then
   * calls {@link #init} with the variables {@link ILineageSinkConfiguration#toSettings} gives, and
   * with no others. Null when the sink can only be configured with variables.
   */
  default ILineageSinkConfiguration newConfiguration() {
    return null;
  }

  /**
   * How the sink's delivery is going, for Hop GUI and the Hop Server status page. Called from any
   * thread, often: keep it cheap. Null, the default, when the sink doesn't keep count.
   */
  default LineageSinkHealth health() {
    return null;
  }

  /**
   * Makes this sink take only the events of {@link org.apache.hop.lineage.LineageDefinitions}: what
   * pipelines and workflows are and what they read and write, published without running them (see
   * {@link org.apache.hop.lineage.LineagePublisher}). Called once, before {@link #init}, on a sink
   * started for that publication alone.
   *
   * <p>The runs in those events are made up. A sink that writes what they describe, and not their
   * runs, returns true. The default is false: such a sink is not used to publish, since it would
   * record runs that never happened.
   */
  default boolean publishDefinitionsOnly() {
    return false;
  }

  /**
   * Waits until the events handed over so far are delivered, at most {@code timeoutMs}, or until a
   * delivery fails: {@link #health()} says what went wrong. The default returns at once, for a sink
   * that is done with the events when {@link #accept} returns.
   */
  default void awaitDelivery(long timeoutMs) throws InterruptedException {
    // Nothing is left to deliver
  }

  /** Called when the hub shuts down or sinks are reloaded. */
  default void shutdown() throws HopException {
    // default no-op
  }
}
