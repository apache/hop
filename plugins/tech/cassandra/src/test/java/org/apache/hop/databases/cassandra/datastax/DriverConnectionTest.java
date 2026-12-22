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

package org.apache.hop.databases.cassandra.datastax;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.hop.databases.cassandra.util.CassandraUtils;
import org.junit.jupiter.api.Test;

class DriverConnectionTest {

  /** The socket timeout of a connection limits connecting and each query, #10164. */
  @Test
  void theSocketTimeoutLimitsConnectingAndEachQuery() {
    DriverConnection connection = new DriverConnection("localhost", 9042, "dc1");
    Map<String, String> options = new HashMap<>();
    options.put(CassandraUtils.ConnectionOptions.SOCKET_TIMEOUT, " 10000 ");
    connection.setAdditionalOptions(options);

    try (DriverConfigLoader loader = connection.getConfigLoader()) {
      DriverExecutionProfile profile = loader.getInitialConfig().getDefaultProfile();

      assertEquals(
          Duration.ofSeconds(10),
          profile.getDuration(DefaultDriverOption.CONNECTION_CONNECT_TIMEOUT));
      assertEquals(
          Duration.ofSeconds(10), profile.getDuration(DefaultDriverOption.REQUEST_TIMEOUT));
    }
  }

  @Test
  void withoutASocketTimeoutTheDriverDefaultsApply() {
    DriverConnection connection = new DriverConnection("localhost", 9042, "dc1");

    try (DriverConfigLoader loader = connection.getConfigLoader()) {
      DriverExecutionProfile profile = loader.getInitialConfig().getDefaultProfile();

      assertEquals(
          Duration.ofSeconds(5),
          profile.getDuration(DefaultDriverOption.CONNECTION_CONNECT_TIMEOUT));
      assertEquals(Duration.ofSeconds(2), profile.getDuration(DefaultDriverOption.REQUEST_TIMEOUT));
    }
  }
}
