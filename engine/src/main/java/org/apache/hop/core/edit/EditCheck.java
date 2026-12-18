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

package org.apache.hop.core.edit;

/**
 * What checking one edit of a batch found.
 *
 * @param blocked true when the edit cannot be applied
 * @param message why it is blocked, or a warning about an edit that can be applied; null when there
 *     is nothing to say
 */
public record EditCheck(boolean blocked, String message) {

  private static final EditCheck OK = new EditCheck(false, null);

  public static EditCheck ok() {
    return OK;
  }

  public static EditCheck warning(String message) {
    return new EditCheck(false, message);
  }

  public static EditCheck blocked(String message) {
    return new EditCheck(true, message);
  }

  /** A warning: the edit can be applied, but there is something to say about it. */
  public boolean isWarning() {
    return !blocked && message != null;
  }
}
