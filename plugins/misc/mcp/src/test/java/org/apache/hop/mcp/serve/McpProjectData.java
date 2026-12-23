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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Reads the text of a tool of project text the way a client does. */
final class McpProjectData {
  private static final Pattern WRAPPED =
      Pattern.compile(
          Pattern.quote(McpTools.PROJECT_DATA_NOTICE)
              + "\n<(project-data-[0-9a-f]{16})>\n(.*)\n</\\1>",
          Pattern.DOTALL);

  private McpProjectData() {}

  /** The text between the tags, after checking that the text is wrapped and how. */
  static String unwrap(String text) {
    Matcher matcher = WRAPPED.matcher(text);
    assertTrue(matcher.matches(), () -> "Not wrapped as project data: " + text);
    String body = matcher.group(2);
    // The tags have an id the text inside can't know: it never closes them early
    assertEquals(-1, body.indexOf("</" + matcher.group(1)), text);
    return body;
  }

  /** The id of the tags of a wrapped text. */
  static String tag(String text) {
    Matcher matcher = WRAPPED.matcher(text);
    assertTrue(matcher.matches(), () -> "Not wrapped as project data: " + text);
    return matcher.group(1);
  }
}
