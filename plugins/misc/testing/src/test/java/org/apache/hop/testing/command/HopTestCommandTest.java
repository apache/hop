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

package org.apache.hop.testing.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Paths;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Paths given to {@code hop test} are relative to the folder it was run from. */
class HopTestCommandTest {

  private String origin;

  @BeforeEach
  void setUp() {
    origin = System.getProperty("hop.origin.dir");
    System.setProperty("hop.origin.dir", "/work/project");
  }

  @AfterEach
  void tearDown() {
    if (origin == null) {
      System.clearProperty("hop.origin.dir");
    } else {
      System.setProperty("hop.origin.dir", origin);
    }
  }

  @Test
  void aRelativePathIsRelativeToWhereTheCommandRan() {
    HopTestCommand command = new HopTestCommand();
    Variables variables = new Variables();
    variables.setVariable("OUT", "/ci/results");
    command.setVariables(variables);

    assertEquals(
        Paths.get("/work/project/pipelines/sales").toString(),
        command.fromOrigin("pipelines/sales"));
    assertEquals(
        Paths.get("/work/project/target/hop-tests.xml").toString(),
        command.fromOrigin("./target/hop-tests.xml"));
    assertEquals(
        Paths.get("/ci/results/tests.json").toString(), command.fromOrigin("${OUT}/tests.json"));
    assertEquals("s3://bucket/tests.json", command.fromOrigin("s3://bucket/tests.json"));
  }
}
