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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.templates.TemplateFixtures;
import org.junit.jupiter.api.Test;

class ContentReviewTest {

  @Test
  void listsScriptsAndShellActions() {
    List<ReviewItem> items = ContentReview.review("load.hpl", TemplateFixtures.PIPELINE);
    assertEquals(1, items.size());
    assertTrue(items.get(0).getWhat().contains("Script it"), items.get(0).getWhat());

    String workflow =
        """
        <workflow>
          <actions>
            <action>
              <name>Run it</name>
              <description/>
              <type>SHELL</type>
            </action>
            <action>
              <name>Start</name>
              <type>SPECIAL</type>
            </action>
          </actions>
        </workflow>
        """;
    List<ReviewItem> actions = ContentReview.review("main.hwf", workflow);
    assertEquals(1, actions.size());
    assertTrue(actions.get(0).getWhat().contains("Run it"));
  }

  @Test
  void listsPathsOutsideTheProject() {
    String xml =
        "<pipeline><a>/etc/passwd</a><b>${PROJECT_HOME}/in.csv</b><c>../shared/x.csv</c>"
            + "<d>C:\\data\\x.csv</d><e>some text / with slashes</e></pipeline>";
    List<ReviewItem> items = ContentReview.review("p.hpl", xml);
    assertEquals(3, items.size(), items.toString());
  }

  @Test
  void projectRelativePathsAreFine() {
    assertFalse(ContentReview.isOutsideProject("${PROJECT_HOME}/data"));
    assertFalse(ContentReview.isOutsideProject("data/in.csv"));
    assertTrue(ContentReview.isOutsideProject("/opt/data/in.csv"));
  }
}
