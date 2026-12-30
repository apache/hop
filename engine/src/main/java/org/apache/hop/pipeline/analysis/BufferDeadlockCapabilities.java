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

package org.apache.hop.pipeline.analysis;

import java.util.List;
import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopException;

/** Optional, conservative static facts supplied by transform metadata, not by plugin ID. */
public interface BufferDeadlockCapabilities {
  enum InputMode {
    UNKNOWN,
    /** Can poll all available inputs without requiring a particular input to advance. */
    READ_ANY,
    /** May wait on a specific input or consume inputs in phases. */
    COORDINATED
  }

  /** Upper bound on normal outputs of one copy (not an estimate). */
  enum OutputBound {
    UNKNOWN,
    ONE,
    /** At most one output per input row when there is at least one inbound hop. */
    PER_INPUT,
    /** At most the product of the input counts when there is at least one inbound hop. */
    CARTESIAN
  }

  default InputMode bufferInputMode() {
    return InputMode.UNKNOWN;
  }

  /**
   * Complete list of named completion dependencies in addition to normal inbound hops, including
   * transforms monitored without a hop. Return null for an unresolved wait.
   */
  default List<String> bufferCompletionDependencies() {
    return bufferWaitsBeforeReading() ? null : List.of();
  }

  /** Waits for completion before polling, then reads any available input. */
  default boolean bufferWaitsBeforeReading() {
    return false;
  }

  /** For an ordered two-input reader, the input drained to EOF before reading the other. */
  default String bufferFirstInput() {
    return null;
  }

  default OutputBound bufferOutputBound() {
    return OutputBound.UNKNOWN;
  }

  /**
   * Derive a complete schema and optional constant values without I/O or resolving variables.
   * Unknown input schemas are represented by null entries; return null if the schema is unknown.
   */
  default StaticRow bufferOutputRow(List<StaticRow> inputs, String name) throws HopException {
    return null;
  }

  /** Normal row routing, if defined by a condition. Empty targets mean no explicit routing. */
  default ConditionalRoute bufferConditionalRoute() {
    return null;
  }

  record ConditionalRoute(Condition condition, String trueTarget, String falseTarget) {}
}
