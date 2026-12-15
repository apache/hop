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
package org.apache.hop.databases.h2;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.hop.core.DbCache;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.SshJumpHost;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.scope.IHopScope;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Issue 9999: what Database.getQueryFields may take from the cache, on real databases. */
class H2QueryFieldsCacheTest {

  private static final String SQL = "SELECT * FROM customer";
  private static final String[] FIELDS_ONE = {"ID", "NAME"};
  private static final String[] FIELDS_TWO = {"CODE", "CITY", "ZIP"};

  private final List<Database> connected = new ArrayList<>();
  private String one;
  private String two;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    String id = UUID.randomUUID().toString().replace("-", "");
    one = "one" + id;
    two = "two" + id;
    connect(meta("mem:" + one), new Variables())
        .execStatements(
            "CREATE TABLE customer(id INT, name VARCHAR(20));"
                + "CREATE TABLE q(\"Id\" INT, \"ID\" INT);"
                + "CREATE SCHEMA other;"
                + "CREATE TABLE other.customer(code INT, city VARCHAR(20), zip INT);");
    connect(meta("mem:" + two), new Variables())
        .execStatements("CREATE TABLE customer(code INT, city VARCHAR(20), zip INT);");
    DbCache.clearAll();
  }

  @AfterEach
  void tearDown() {
    DbCache.setScope(null);
    DbCache.clearAll();
    connected.forEach(Database::disconnect);
  }

  @Test
  void twoConnectionsWithTheSameName() throws Exception {
    Database first = connect(meta("mem:" + one), new Variables());
    Database second = connect(meta("mem:" + two), new Variables());

    assertArrayEquals(FIELDS_ONE, fields(first, SQL));
    assertArrayEquals(FIELDS_TWO, fields(second, SQL));
    assertArrayEquals(FIELDS_ONE, fields(first, SQL));
  }

  @Test
  void oneConnectionWithAVariable() throws Exception {
    DatabaseMeta meta = meta("mem:${DB}");

    assertArrayEquals(FIELDS_ONE, fields(connect(meta, variables(one)), SQL));
    assertArrayEquals(FIELDS_TWO, fields(connect(meta, variables(two)), SQL));
  }

  @Test
  void aManualUrlWithAVariable() throws Exception {
    DatabaseMeta meta = meta("");
    meta.setManualUrl("jdbc:h2:mem:${DB}");

    assertArrayEquals(FIELDS_ONE, fields(connect(meta, variables(one)), SQL));
    assertArrayEquals(FIELDS_TWO, fields(connect(meta, variables(two)), SQL));
  }

  @Test
  void connectSqlThatSelectsAnotherSchema() throws Exception {
    DatabaseMeta other = meta("mem:" + one);
    other.setConnectSql("SET SCHEMA other");

    assertArrayEquals(FIELDS_ONE, fields(connect(meta("mem:" + one), new Variables()), SQL));
    assertArrayEquals(FIELDS_TWO, fields(connect(other, new Variables()), SQL));
  }

  @Test
  void sqlThatOnlyDiffersInCase() throws Exception {
    Database db = connect(meta("mem:" + one), new Variables());

    assertArrayEquals(new String[] {"Id"}, fields(db, "SELECT \"Id\" FROM q"));
    assertArrayEquals(new String[] {"ID"}, fields(db, "SELECT \"ID\" FROM q"));
  }

  @Test
  void theSameConnectionIsAnsweredFromTheCache() throws Exception {
    fields(connect(meta("mem:" + one), new Variables()), SQL);

    // Not connected: only the cache can answer.
    assertNotNull(database(meta("mem:" + one), new Variables()).getQueryFields(SQL, false));
    assertEquals(1, DbCache.getInstance().size());
  }

  @Test
  void theServersOfAnSshTunnelArePartOfTheConnection() throws Exception {
    // Not connected. The entry of the connection without a tunnel must not answer for these.
    fields(connect(meta("mem:" + one), new Variables()), SQL);
    DatabaseMeta tunnel = meta("mem:" + one);
    tunnel.getIDatabase().setSshTunnelEnabled(true);
    tunnel.getIDatabase().setSshTunnelHost("bastion");
    tunnel
        .getIDatabase()
        .setSshTunnelJumpHosts(
            List.of(new SshJumpHost("jump", "22", "user", null, null, null, null)));

    assertNull(database(tunnel, new Variables()).getQueryFields(SQL, false));
  }

  @Test
  void aTenantWithTheSameSettingsDoesNotSeeTheCacheOfAnother() throws Exception {
    DbCache.setScope(IHopScope.inheritedByThreads());
    DbCache.setInstance(new DbCache());
    fields(connect(meta("mem:" + one), new Variables()), SQL);
    assertNotNull(database(meta("mem:" + one), new Variables()).getQueryFields(SQL, false));

    // The other tenant entered the same URL and user, and never got a connection.
    DbCache.setInstance(new DbCache());
    assertNull(database(meta("mem:" + one), new Variables()).getQueryFields(SQL, false));

    DbCache.setInstance(null);
    assertNull(database(meta("mem:" + one), new Variables()).getQueryFields(SQL, false));
  }

  private static DatabaseMeta meta(String databaseName) {
    return new DatabaseMeta("crm", "H2", "Native", "", databaseName, "", "sa", "");
  }

  private static IVariables variables(String databaseName) {
    IVariables variables = new Variables();
    variables.setVariable("DB", databaseName);
    return variables;
  }

  private static Database database(DatabaseMeta meta, IVariables variables) {
    return new Database(new LoggingObject("cache"), variables, meta);
  }

  private Database connect(DatabaseMeta meta, IVariables variables) throws Exception {
    Database db = database(meta, variables);
    db.connect();
    connected.add(db);
    return db;
  }

  private static String[] fields(Database db, String sql) throws Exception {
    return db.getQueryFields(sql, false).getFieldNames();
  }
}
