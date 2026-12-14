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

package org.apache.hop.ui.hopgui;

import org.apache.hop.core.Const;

/** The part of a status message that fits the status bar, see {@link HopGui#showStatusMessage}. */
public class StatusLine {

  /** The longest status line shown in full; a longer one is cut off, its tooltip has it all. */
  public static final int MAX_LENGTH = 120;

  private StatusLine() {
    // Utility class
  }

  /**
   * The first line of a message, shortened to {@link #MAX_LENGTH} characters.
   *
   * @param message the message, may be null
   * @return the line to show, empty when there is none
   */
  public static String of(String message) {
    String firstLine = Const.NVL(message, "").strip().lines().findFirst().orElse("");
    if (firstLine.length() > MAX_LENGTH) {
      firstLine = firstLine.substring(0, MAX_LENGTH - 1) + "…";
    }
    return firstLine;
  }
}
