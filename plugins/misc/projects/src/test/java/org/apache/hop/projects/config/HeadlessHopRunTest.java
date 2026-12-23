/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.projects.config;

import java.nio.file.Path;
import org.apache.hop.run.HeadlessProjectRun;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HeadlessHopRunTest {
  @Test
  void runsPipelineFromProjectHomeWithoutGui(@TempDir final Path work) throws Exception {
    HeadlessProjectRun.run(
        work,
        """
        <pipeline>
          <info><name>headless</name></info>
          <transform><name>Dummy</name><type>Dummy</type><copies>1</copies></transform>
        </pipeline>
        """);
  }
}
