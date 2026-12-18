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

package org.apache.hop.templates.engine;

import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.hop.templates.model.VariableScope;

/** One variable of a template and what happens to it. */
@Getter
@AllArgsConstructor
public class PlannedVariable {

  /** What happens to a variable. */
  public enum Action {
    /** The value is written. */
    SET,
    /** The project or environment has the variable already, and its value is kept. */
    KEEP,
    /** There is no value and no place for it: the user sets it by hand. */
    NOT_SET
  }

  private final String name;
  private final VariableScope scope;

  /** The value to write; never shown for a secret. */
  private final String value;

  private final boolean secret;
  private final Action action;
  private final String description;
}
