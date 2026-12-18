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

/**
 * Something in a template a user should look at before adding it: a script, a shell command, SQL, a
 * call to another system or a path outside the project. Nothing in a template runs when it is
 * added; these run when the user runs the pipeline or workflow.
 */
@Getter
@AllArgsConstructor
public class ReviewItem {
  /** The file in the template. */
  private final String file;

  /** What it is, such as "Shell action 'Clean up'". */
  private final String what;
}
