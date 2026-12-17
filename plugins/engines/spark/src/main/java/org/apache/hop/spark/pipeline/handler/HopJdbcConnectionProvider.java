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

package org.apache.hop.spark.pipeline.handler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.hop.core.database.JdbcClientInfo;
import org.apache.hop.core.exception.HopException;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.execution.datasources.jdbc.connection.BasicConnectionProvider;
import org.apache.spark.sql.jdbc.JdbcConnectionProvider;
import scala.collection.immutable.Map;
import scala.jdk.javaapi.CollectionConverters;

/** Adds Hop's session client info to Spark's ordinary (non-Kerberos) JDBC connections. */
@Slf4j
public final class HopJdbcConnectionProvider extends JdbcConnectionProvider {

  private static final String NAME = "hop-client-info";
  private static final String PROVIDER_OPTION = "connectionprovider";
  private static final String CLIENT_INFO_OPTION = "hop.jdbc.clientinfo";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final BasicConnectionProvider basic = new BasicConnectionProvider();

  static DataFrameReader withClientInfo(DataFrameReader reader, Properties clientInfo)
      throws HopException {
    try {
      // One option preserves case-sensitive client info keys and travels with Spark's JDBC options
      // from schema discovery on the driver to connection creation in each executor task.
      return reader
          .option(PROVIDER_OPTION, NAME)
          .option(CLIENT_INFO_OPTION, MAPPER.writeValueAsString(clientInfo));
    } catch (JsonProcessingException e) {
      throw new HopException("Could not serialize JDBC client info for Spark", e);
    }
  }

  @Override
  public String name() {
    return NAME;
  }

  @Override
  public boolean canHandle(Driver driver, Map<String, String> options) {
    // Spark checks all providers even when a name is specified. Never compete with its built-in
    // providers for an ordinary read or take over a connection that requires Kerberos.
    var javaOptions = CollectionConverters.asJava(options);
    return NAME.equals(javaOptions.get(PROVIDER_OPTION))
        && javaOptions.containsKey(CLIENT_INFO_OPTION)
        && basic.canHandle(driver, options.removed(CLIENT_INFO_OPTION));
  }

  @Override
  @SneakyThrows(SQLException.class)
  public Connection getConnection(Driver driver, Map<String, String> options) {
    Properties clientInfo;
    try {
      clientInfo =
          MAPPER.readValue(
              CollectionConverters.asJava(options).get(CLIENT_INFO_OPTION), Properties.class);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid Spark JDBC client info option", e);
    }

    // Spark forwards unknown JDBC options to Driver.connect. Strip our transport option first;
    // BasicConnectionProvider handles the URL and all remaining options exactly as before.
    Connection connection = basic.getConnection(driver, options.removed(CLIENT_INFO_OPTION));
    if (connection != null) {
      try {
        JdbcClientInfo.apply(connection, clientInfo, log::warn);
      } catch (SQLException | RuntimeException e) {
        try {
          connection.close();
        } catch (SQLException | RuntimeException closeFailure) {
          e.addSuppressed(closeFailure);
        }
        throw e;
      }
    }
    return connection;
  }

  @Override
  public boolean modifiesSecurityContext(Driver driver, Map<String, String> options) {
    return false;
  }
}
