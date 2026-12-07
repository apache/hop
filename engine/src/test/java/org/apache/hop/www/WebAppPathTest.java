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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebAppPathTest {

  @Test
  void noWebAppNameGivesAnEmptyPath() {
    assertEquals("", WebAppPath.of(null));
    assertEquals("", WebAppPath.of(""));
    assertEquals("", WebAppPath.of("  "));
    assertEquals("", WebAppPath.of("/"));
  }

  @Test
  void slashesAroundAndBetweenSegmentsAreIgnored() {
    assertEquals("/myapp", WebAppPath.of("myapp"));
    assertEquals("/myapp", WebAppPath.of("/myapp"));
    assertEquals("/myapp", WebAppPath.of("myapp/"));
    assertEquals("/myapp", WebAppPath.of(" /myapp/ "));
    assertEquals("/etl/prod", WebAppPath.of("etl/prod"));
    assertEquals("/etl/prod", WebAppPath.of("/etl//prod/"));
    assertEquals("/my-app_1.0~x", WebAppPath.of("my-app_1.0~x"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "my app",
        "my%20app",
        "..",
        "a/../b",
        "./a",
        "a?b",
        "a#b",
        "a;b",
        "a\\b",
        "${APP}"
      })
  void anythingButAPlainPathIsRejected(String webAppName) {
    assertThrows(IllegalArgumentException.class, () -> WebAppPath.of(webAppName));
  }
}
