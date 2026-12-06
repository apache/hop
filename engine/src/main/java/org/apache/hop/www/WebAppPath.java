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

package org.apache.hop.www;

import java.util.regex.Pattern;

/**
 * The path a Hop server is published under, set with {@code webAppName} in the server
 * configuration. A server with web app name {@code myapp} answers {@code /myapp/hop/status/} as
 * well as {@code /hop/status/}; a client with the same web app name in its server metadata calls
 * the first form.
 */
public final class WebAppPath {

  /** One path segment: unreserved URL characters only, so the path never needs encoding. */
  private static final Pattern SEGMENT = Pattern.compile("[A-Za-z0-9._~-]+");

  private WebAppPath() {
    // Static helpers only
  }

  /**
   * Turn a (variable resolved) web app name into a path prefix. Leading, trailing and repeated
   * slashes are ignored, so {@code myapp}, {@code /myapp} and {@code myapp/} all give {@code
   * /myapp}; {@code etl/prod} gives {@code /etl/prod}.
   *
   * @param webAppName the resolved web app name, may be null or empty
   * @return the path prefix starting with a slash and without a trailing slash, or an empty string
   *     when no web app name is set
   * @throws IllegalArgumentException when a segment holds anything other than letters, digits and
   *     {@code . _ ~ -}, or is {@code .} or {@code ..}
   */
  public static String of(String webAppName) {
    if (webAppName == null) {
      return "";
    }
    StringBuilder path = new StringBuilder();
    for (String segment : webAppName.trim().split("/")) {
      if (segment.isEmpty()) {
        continue;
      }
      if (!SEGMENT.matcher(segment).matches() || ".".equals(segment) || "..".equals(segment)) {
        throw new IllegalArgumentException(
            "Invalid web app name '"
                + webAppName
                + "': use letters, digits and . _ ~ - in segments separated by /");
      }
      path.append('/').append(segment);
    }
    return path.toString();
  }
}
