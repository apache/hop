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

package org.apache.hop.core.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Logger;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/** The database plugin prepares a connection before the user's connect SQL runs. */
@ExtendWith(RestoreHopEnvironmentExtension.class)
class DatabaseInitializeConnectionTest {

  private static final List<String> EVENTS = new CopyOnWriteArrayList<>();

  private static Connection nextConnection;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            InitializingDatabaseMeta.class.getName(),
            DatabasePluginType.class,
            DatabaseMetaPlugin.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    EVENTS.clear();
    nextConnection = mock(Connection.class, RETURNS_DEEP_STUBS);
    Statement statement = mock(Statement.class);
    when(statement.execute(anyString()))
        .thenAnswer(
            invocation -> {
              EVENTS.add("sql " + invocation.getArgument(0));
              return false;
            });
    when(nextConnection.createStatement()).thenReturn(statement);
    InitializingDatabaseMeta.failure = null;
  }

  private static Database database() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new InitializingDatabaseMeta());
    databaseMeta.setName("initializing");
    databaseMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    databaseMeta.setConnectSql("SET search_path = setup");
    return new Database(
        new SimpleLoggingObject("test", LoggingObjectType.GENERAL, null),
        new Variables(),
        databaseMeta);
  }

  @Test
  void thePluginPreparesTheConnectionBeforeTheConnectSql() throws Exception {
    Database database = database();
    database.connect();

    assertEquals(List.of("connect", "initialize", "sql SET search_path = setup"), EVENTS);
    assertSame(nextConnection, database.getConnection());
    verify(nextConnection, never()).setClientInfo(anyString(), anyString());
  }

  @Test
  void clientInfoIsAppliedBeforePluginInitializationAndConnectSql() throws Exception {
    Database database = database();
    database.getDatabaseMeta().addClientInfo("INITIALIZING", "ApplicationName", "${APP_NAME}");
    database.setVariable("APP_NAME", "Hop test");
    doAnswer(
            invocation -> {
              EVENTS.add("client info");
              return null;
            })
        .when(nextConnection)
        .setClientInfo("ApplicationName", "Hop test");

    database.connect();

    assertEquals(
        List.of("connect", "client info", "initialize", "sql SET search_path = setup"), EVENTS);
    assertSame(nextConnection, database.getConnection());
  }

  @Test
  void unsupportedClientInfoWarnsWithoutValuesAndDoesNotStopOtherProperties() throws Exception {
    Properties properties = new Properties();
    properties.setProperty("Rejected", "hidden-value");
    properties.setProperty("Unsupported", "hidden-value");
    properties.setProperty("Accepted", "Hop test");
    doAnswer(
            invocation -> {
              throw new SQLClientInfoException("hidden-value", null);
            })
        .when(nextConnection)
        .setClientInfo("Rejected", "hidden-value");
    doAnswer(
            invocation -> {
              throw new SQLFeatureNotSupportedException("hidden-value");
            })
        .when(nextConnection)
        .setClientInfo("Unsupported", "hidden-value");
    List<String> warnings = new ArrayList<>();

    JdbcClientInfo.apply(nextConnection, properties, warnings::add);

    verify(nextConnection).setClientInfo("Accepted", "Hop test");
    assertEquals(2, warnings.size());
    assertTrue(
        warnings.stream().allMatch(w -> w.startsWith("Warning:") && !w.contains("hidden-value")));
    assertTrue(
        warnings.stream()
            .anyMatch(w -> w.contains("'Rejected'") && w.contains("SQLClientInfoException")));
    assertTrue(
        warnings.stream()
            .anyMatch(
                w -> w.contains("'Unsupported'") && w.contains("SQLFeatureNotSupportedException")));
  }

  @Test
  void aConnectionThatCannotBePreparedIsClosedAndTheConnectFails() throws Exception {
    InitializingDatabaseMeta.failure = new HopDatabaseException("no extension");
    Database database = database();

    HopDatabaseException failure = assertThrows(HopDatabaseException.class, database::connect);

    assertSame(InitializingDatabaseMeta.failure, failure.getCause());
    assertEquals(List.of("connect", "initialize"), EVENTS);
    verify(nextConnection).close();
    assertNull(database.getConnection());
  }

  /** A dialect that records when it is asked to prepare a connection. */
  @DatabaseMetaPlugin(type = "INITIALIZING", typeDescription = "Initializing test database")
  public static class InitializingDatabaseMeta extends NoneDatabaseMeta {
    static HopDatabaseException failure;

    @Override
    public String getDriverClass() {
      return RecordingDriver.class.getName();
    }

    @Override
    public String getURL(String hostname, String port, String databaseName) {
      return RecordingDriver.URL;
    }

    @Override
    public void initializeConnection(Connection connection, IVariables variables, ILogChannel log)
        throws HopDatabaseException {
      EVENTS.add("initialize");
      if (failure != null) {
        throw failure;
      }
    }
  }

  /** Hands out the connection the test prepared. */
  public static final class RecordingDriver implements Driver {
    static final String URL = "jdbc:hop-initialize-test:";

    static {
      try {
        DriverManager.registerDriver(new RecordingDriver());
      } catch (SQLException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    @Override
    public Connection connect(String url, Properties info) {
      if (!acceptsURL(url)) {
        return null;
      }
      EVENTS.add("connect");
      return nextConnection;
    }

    @Override
    public boolean acceptsURL(String url) {
      return url != null && url.startsWith(URL);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
      return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
      return 1;
    }

    @Override
    public int getMinorVersion() {
      return 0;
    }

    @Override
    public boolean jdbcCompliant() {
      return false;
    }

    @Override
    public Logger getParentLogger() {
      return Logger.getGlobal();
    }
  }
}
