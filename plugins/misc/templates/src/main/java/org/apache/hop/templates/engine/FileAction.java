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

/** What happens to one file of a template. */
public enum FileAction {
  /** The file is new. */
  ADD,
  /** The project has the same file already. */
  SKIP_IDENTICAL,
  /** The project has another file by that name, and it is kept. */
  SKIP_CONFLICT,
  /** The project has another file by that name, and it is replaced. */
  OVERWRITE,
  /** The project has another file by that name, so the file is added under a new name. */
  RENAME;

  public boolean writes() {
    return this == ADD || this == OVERWRITE || this == RENAME;
  }
}
