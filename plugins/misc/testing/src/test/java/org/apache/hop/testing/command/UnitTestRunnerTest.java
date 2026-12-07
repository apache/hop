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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.testing.PipelineUnitTest;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Which unit tests {@code hop test} runs. */
class UnitTestRunnerTest {

  @TempDir Path project;

  private MemoryMetadataProvider provider;
  private UnitTestRunner runner;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    Files.createDirectories(project.resolve("sales"));
    Files.createDirectories(project.resolve("hr"));
    Files.writeString(project.resolve("sales/orders.hpl"), "<pipeline/>");
    Files.writeString(project.resolve("sales/returns.hpl"), "<pipeline/>");
    Files.writeString(project.resolve("hr/people.hpl"), "<pipeline/>");
    provider = new MemoryMetadataProvider();
    save("orders-totals", "sales/orders.hpl");
    save("Orders-empty", "sales/orders.hpl");
    save("returns", "sales/returns.hpl");
    save("people", "hr/people.hpl");
    runner =
        new UnitTestRunner(
            provider,
            new Variables(),
            new SimpleLoggingObject("test", LoggingObjectType.GENERAL, null),
            LogLevel.MINIMAL);
  }

  private void save(String name, String pipeline) throws HopException {
    PipelineUnitTest test = new PipelineUnitTest();
    test.setName(name);
    test.setPipelineFilename(project.resolve(pipeline).toString());
    provider.getSerializer(PipelineUnitTest.class).save(test);
  }

  private static List<String> names(List<PipelineUnitTest> tests) {
    return tests.stream().map(PipelineUnitTest::getName).toList();
  }

  @Test
  void withoutNamesOrATargetEveryTestRunsInNameOrder() throws Exception {
    assertEquals(
        List.of("orders-totals", "Orders-empty", "people", "returns").stream()
            .sorted(String.CASE_INSENSITIVE_ORDER)
            .toList(),
        names(runner.select(List.of(), null)));
  }

  @Test
  void aPipelineFileSelectsItsTests() throws Exception {
    assertEquals(
        List.of("Orders-empty", "orders-totals"),
        names(runner.select(List.of(), project.resolve("sales/orders.hpl").toString())));
  }

  @Test
  void aFolderSelectsTheTestsOfThePipelinesInIt() throws Exception {
    assertEquals(
        List.of("Orders-empty", "orders-totals", "returns"),
        names(runner.select(List.of(), project.resolve("sales").toString())));
    assertTrue(runner.select(List.of(), project.resolve("sales").toString() + "/").size() == 3);
  }

  @Test
  void namesSelectTestsInTheOrderGiven() throws Exception {
    assertEquals(
        List.of("returns", "people"), names(runner.select(List.of("returns", "people"), null)));
  }

  @Test
  void anUnknownTestOrTargetIsAnError() {
    HopException unknownTest =
        assertThrows(HopException.class, () -> runner.select(List.of("nope"), null));
    assertTrue(unknownTest.getMessage().contains("'nope'"), unknownTest.getMessage());
    HopException unknownTarget =
        assertThrows(
            HopException.class,
            () -> runner.select(List.of(), project.resolve("missing").toString()));
    assertTrue(unknownTarget.getMessage().contains("missing"), unknownTarget.getMessage());
  }
}
