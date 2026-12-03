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

package org.apache.hop.pipeline.transforms.update;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.IDatabaseFactory;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins the runs of {@link UpdateComparePins} on H2 (one row per statement, MARKS_FAILED_ROWS) and
 * DuckDB (an UPDATE of several rows, LOSES_WHOLE_BATCH), with "Compare in database" off. Set the
 * system property {@code hop.update.pins.write} to a file to write the lines of the code as it is
 * instead of comparing them.
 */
class UpdateComparePinTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  static DatabaseMeta h2() {
    return UpdateRecoveredBatchPinTest.h2();
  }

  static DatabaseMeta duckDb() {
    return UpdateRecoveredBatchPinTest.duckDb(folder);
  }

  static IDatabaseFactory database(String name) {
    return "H2".equals(name) ? UpdateComparePinTest::h2 : UpdateComparePinTest::duckDb;
  }

  static Stream<Arguments> pins() {
    List<Arguments> arguments = new ArrayList<>();
    for (String database : List.of("H2", "DuckDB")) {
      for (Mode mode : Mode.values()) {
        for (Key key : Key.values()) {
          for (Scenario scenario : Scenario.values()) {
            arguments.add(Arguments.of(database, mode, key, scenario));
          }
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} {3}")
  @MethodSource("pins")
  void runsAsBefore(String database, Mode mode, Key key, Scenario scenario) throws Exception {
    String name = UpdateComparePins.name(database, mode, key, scenario);
    String actual = UpdateComparePins.pin(database(database), mode, key, scenario);

    String write = System.getProperty("hop.update.pins.write");
    if (write != null) {
      Files.writeString(
          Path.of(write),
          name + " => " + actual + "\n",
          StandardCharsets.UTF_8,
          StandardOpenOption.CREATE,
          StandardOpenOption.APPEND);
      return;
    }
    Map<String, String> expected = UpdateComparePins.expected();
    assertNotNull(expected.get(name), "no pin for " + name);
    assertEquals(expected.get(name), actual, name);
  }
}
