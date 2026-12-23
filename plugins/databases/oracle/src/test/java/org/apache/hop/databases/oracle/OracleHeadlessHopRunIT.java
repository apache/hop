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
package org.apache.hop.databases.oracle;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.apache.hop.junit.batch.DownloadedJdbcDriver;
import org.apache.hop.run.HeadlessProjectRun;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class OracleHeadlessHopRunIT {
  private static final String PASSWORD = "HopRun2026";

  @Test
  void queriesOracleUsingProjectMetadataWithoutGui(@TempDir final Path work) throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    final var driver =
        DownloadedJdbcDriver.downloadJar(
            new OracleDatabaseMeta().getDriverDownload(), Path.of("target", "jdbc-drivers"));
    try (final var oracle =
        new GenericContainer<>("gvenzl/oracle-free:23-slim-faststart")
            .withEnv("ORACLE_PASSWORD", PASSWORD)
            .withEnv("APP_USER", "hoptest")
            .withEnv("APP_USER_PASSWORD", PASSWORD)
            .withExposedPorts(1521)
            .waitingFor(
                Wait.forLogMessage(".*DATABASE IS READY TO USE!.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(8)))) {
      oracle.start();
      final var connections = Files.createDirectories(work.resolve("project/metadata/rdbms"));
      Files.writeString(
          connections.resolve("oracle.json"),
          """
          {"name":"oracle", "rdbms":{"ORACLE":{
            "pluginId":"ORACLE", "accessType":0, "hostname":"%s", "port":"%d",
            "connectionType":"SERVICE_NAME", "databaseName":"FREEPDB1",
            "username":"hoptest", "password":"%s"
          }}}
          """
              .formatted(oracle.getHost(), oracle.getMappedPort(1521), PASSWORD));
      final var log =
          HeadlessProjectRun.run(
              work,
              """
          <pipeline>
            <info><name>oracle-headless</name></info>
            <order><hop><from>Read</from><to>Log</to><enabled>Y</enabled></hop></order>
            <transform>
              <name>Read</name><type>TableInput</type><copies>1</copies>
              <connection>oracle</connection>
              <sql>SELECT 'ORACLE_LIVE_OK:' || (6 * 7) || ':' ||
                SYS_CONTEXT('USERENV','CON_NAME') || ':' || USER AS RESULT FROM dual</sql>
            </transform>
            <transform>
              <name>Log</name><type>WriteToLog</type><copies>1</copies>
              <loglevel>log_level_basic</loglevel><fields/>
            </transform>
          </pipeline>
          """,
              driver);
      assertTrue(log.contains("ORACLE_LIVE_OK:42:FREEPDB1:HOPTEST"), log);
    }
  }
}
