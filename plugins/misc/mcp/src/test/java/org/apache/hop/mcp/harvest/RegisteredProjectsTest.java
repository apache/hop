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

package org.apache.hop.mcp.harvest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RegisteredProjectsTest {

  /** The shape of the projects plugin's own objects, once it has loaded the option. */
  public record Project(String projectName, String projectHome) {
    public String getProjectName() {
      return projectName;
    }

    public String getProjectHome() {
      return projectHome;
    }
  }

  public record Projects(List<Project> projectConfigurations) {
    public List<Project> getProjectConfigurations() {
      return projectConfigurations;
    }
  }

  @Test
  void readsTheOptionAsReadFromTheFile() {
    Map<String, Object> noHome = new HashMap<>();
    noHome.put("projectName", "bare");
    Object option =
        Map.of(
            "projectConfigurations",
            List.of(Map.of("projectName", "sales", "projectHome", "/work/sales"), noHome));
    Map<String, String> expected = new HashMap<>();
    expected.put("sales", "/work/sales");
    expected.put("bare", null);
    assertEquals(expected, RegisteredProjects.fromOption(option));
  }

  @Test
  void readsTheProjectsPluginsObjects() {
    Object option = new Projects(List.of(new Project("sales", "${HOME}/sales")));
    assertEquals(Map.of("sales", "${HOME}/sales"), RegisteredProjects.fromOption(option));
  }

  @Test
  void unknownWhenThereIsNoOption() {
    assertNull(RegisteredProjects.fromOption(null));
    assertNull(RegisteredProjects.fromOption(Map.of("other", "x")));
  }
}
