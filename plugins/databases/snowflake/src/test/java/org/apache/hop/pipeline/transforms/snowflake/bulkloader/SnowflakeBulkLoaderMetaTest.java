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

package org.apache.hop.pipeline.transforms.snowflake.bulkloader;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.databases.snowflake.SnowflakeDatabaseMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SnowflakeBulkLoaderMetaTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void testDefaultTruncateFlagsAreOff() {
    SnowflakeBulkLoaderMeta meta = new SnowflakeBulkLoaderMeta();
    meta.setDefault();

    assertFalse(meta.isTruncateTable());
    assertFalse(meta.isOnlyWhenHaveRows());
  }

  @Test
  void testTruncateTableAccessors() {
    SnowflakeBulkLoaderMeta meta = new SnowflakeBulkLoaderMeta();

    meta.setTruncateTable(true);
    assertTrue(meta.isTruncateTable());

    meta.setTruncateTable(false);
    assertFalse(meta.isTruncateTable());
  }

  @Test
  void testOnlyWhenHaveRowsAccessors() {
    SnowflakeBulkLoaderMeta meta = new SnowflakeBulkLoaderMeta();

    meta.setOnlyWhenHaveRows(true);
    assertTrue(meta.isOnlyWhenHaveRows());

    meta.setOnlyWhenHaveRows(false);
    assertFalse(meta.isOnlyWhenHaveRows());
  }

  @Test
  void copyStatementDeclaresHexBinaryFormat() throws Exception {
    SnowflakeBulkLoaderMeta meta = new SnowflakeBulkLoaderMeta();
    meta.setDefault();
    meta.setTargetTable("orders");

    String sql = meta.getCopyStatement(new Variables(), List.of("/tmp/orders.csv"));

    assertTrue(sql.contains("BINARY_FORMAT = 'HEX'"), sql);
  }

  private static DatabaseMeta connection(boolean quoteAll) {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new SnowflakeDatabaseMeta());
    databaseMeta.setQuoteAllFields(quoteAll);
    return databaseMeta;
  }

  private static SnowflakeBulkLoaderMeta tableStageMeta(String schema, String table) {
    SnowflakeBulkLoaderMeta meta = new SnowflakeBulkLoaderMeta();
    meta.setDefault();
    meta.setLocationTypeById(SnowflakeBulkLoaderMeta.LOCATION_TYPE_TABLE);
    meta.setTargetSchema(schema);
    meta.setTargetTable(table);
    return meta;
  }

  @Test
  void plainNamesAreNotQuoted() throws Exception {
    // Existing loads rely on Snowflake folding unquoted lower case names to upper case.
    SnowflakeBulkLoaderMeta meta = tableStageMeta("public", "my_table");
    DatabaseMeta databaseMeta = connection(false);
    Variables variables = new Variables();

    assertEquals("public.my_table", meta.getSchemaTable(variables, databaseMeta));
    assertEquals("@public.%my_table", meta.getStage(variables, databaseMeta));
    assertTrue(
        meta.getCopyStatement(variables, databaseMeta, List.of("/tmp/my_table_1.gz"))
            .startsWith("COPY INTO public.my_table FROM @public.%my_table/ "));
  }

  @Test
  void quoteAllKeepsTheCaseOfSchemaAndTable() throws Exception {
    SnowflakeBulkLoaderMeta meta = tableStageMeta("lower_schema", "my_Table");
    DatabaseMeta databaseMeta = connection(true);
    Variables variables = new Variables();

    assertEquals("\"lower_schema\".\"my_Table\"", meta.getSchemaTable(variables, databaseMeta));
    assertEquals("@\"lower_schema\".%\"my_Table\"", meta.getStage(variables, databaseMeta));
    assertTrue(
        meta.getCopyStatement(variables, databaseMeta, List.of("/tmp/my_Table_1.gz"))
            .startsWith(
                "COPY INTO \"lower_schema\".\"my_Table\" FROM @\"lower_schema\".%\"my_Table\"/ "));
  }

  @Test
  void copyTargetMatchesTruncateAndSqlButton() {
    // Truncate and the SQL button quote with getQuotedSchemaTableCombination: the load must too.
    SnowflakeBulkLoaderMeta meta = tableStageMeta("my_db.my_schema", "my_table");
    Variables variables = new Variables();
    for (boolean quoteAll : new boolean[] {false, true}) {
      DatabaseMeta databaseMeta = connection(quoteAll);
      assertEquals(
          databaseMeta.getQuotedSchemaTableCombination(variables, "my_db.my_schema", "my_table"),
          meta.getSchemaTable(variables, databaseMeta));
    }
    assertEquals(
        "\"my_db\".\"my_schema\".\"my_table\"", meta.getSchemaTable(variables, connection(true)));
  }

  @Test
  void namesTypedInQuotesAreKept() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta("\"my_schema\"", "\"my_table\"");
    DatabaseMeta databaseMeta = connection(false);
    Variables variables = new Variables();

    assertEquals("\"my_schema\".\"my_table\"", meta.getSchemaTable(variables, databaseMeta));
    assertEquals("@\"my_schema\".%\"my_table\"", meta.getStage(variables, databaseMeta));
  }

  @Test
  void namesWithSpacesAreQuoted() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "my table");

    assertEquals("\"my table\"", meta.getSchemaTable(new Variables(), connection(false)));
    assertEquals("@%\"my table\"", meta.getStage(new Variables(), connection(false)));
  }

  @Test
  void tableStageUsesThePreferredSchemaLikeTheCopyTarget() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "my_table");
    DatabaseMeta databaseMeta = connection(true);
    databaseMeta.setPreferredSchemaName("staging");
    Variables variables = new Variables();

    assertEquals("\"staging\".\"my_table\"", meta.getSchemaTable(variables, databaseMeta));
    assertEquals("@\"staging\".%\"my_table\"", meta.getStage(variables, databaseMeta));
  }

  @Test
  void internalStageNameIsQuotedLikeTheTable() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta("my_schema", "t");
    meta.setLocationTypeById(SnowflakeBulkLoaderMeta.LOCATION_TYPE_INTERNAL_STAGE);
    meta.setStageName("my_stage");

    assertEquals("@my_schema.my_stage", meta.getStage(new Variables(), connection(false)));
    assertEquals("@\"my_schema\".\"my_stage\"", meta.getStage(new Variables(), connection(true)));
  }

  @Test
  void fileNamesAndUserStageDropTheQuotes() {
    // A double quote can't be part of a file name on Windows.
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "\"my_table\"");
    meta.setLocationTypeById(SnowflakeBulkLoaderMeta.LOCATION_TYPE_USER);
    meta.setWorkDirectory("/tmp/work");
    Variables variables = new Variables();

    assertEquals("my_table", meta.getFileTableName(variables));
    assertEquals("@~/my_table", meta.getStage(variables, connection(false)));
    assertTrue(meta.buildFilename(variables, 0, null, 0).contains("my_table_"));
    assertFalse(meta.buildFilename(variables, 0, null, 0).contains("\""));
  }

  @Test
  void tableNameVariableIsResolvedInFileNames() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "${TABLE}");
    meta.setWorkDirectory("/tmp/work");
    Variables variables = new Variables();
    variables.setVariable("TABLE", "\"Orders\"");

    assertEquals("Orders", meta.getFileTableName(variables));
    assertEquals("\"Orders\"", meta.getSchemaTable(variables, connection(false)));
  }

  @Test
  void qualifiedStageNameIsQuotedPartByPart() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "my_table");
    meta.setLocationTypeById(SnowflakeBulkLoaderMeta.LOCATION_TYPE_INTERNAL_STAGE);
    Variables variables = new Variables();

    meta.setStageName("util.my_stage");
    assertEquals("@util.my_stage", meta.getStage(variables, connection(false)));
    assertEquals("@\"util\".\"my_stage\"", meta.getStage(variables, connection(true)));

    meta.setStageName("my_db.util.my_stage");
    assertEquals("@my_db.util.my_stage", meta.getStage(variables, connection(false)));
    assertEquals("@\"my_db\".\"util\".\"my_stage\"", meta.getStage(variables, connection(true)));
  }

  @Test
  void qualifiedTableNameIsQuotedPartByPart() throws Exception {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "myschema.my_table");
    meta.setLocationTypeById(SnowflakeBulkLoaderMeta.LOCATION_TYPE_USER);
    Variables variables = new Variables();

    assertEquals("myschema.my_table", meta.getSchemaTable(variables, connection(false)));
    assertEquals("\"myschema\".\"my_table\"", meta.getSchemaTable(variables, connection(true)));
    assertTrue(
        meta.getCopyStatement(variables, connection(false), List.of("/tmp/f.gz"))
            .startsWith("COPY INTO myschema.my_table FROM @~/myschema.my_table/ "));
    assertEquals(
        "\"my_db\".\"myschema\".\"my_table\"",
        tableStageMeta(null, "my_db.myschema.my_table")
            .getSchemaTable(variables, connection(true)));
  }

  @Test
  void qualifiedTableStagePutsThePercentBeforeTheTable() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "myschema.my_table");
    Variables variables = new Variables();

    assertEquals("@myschema.%my_table", meta.getStage(variables));
    assertEquals("@myschema.%my_table", meta.getStage(variables, connection(false)));
    assertEquals("@\"myschema\".%\"my_table\"", meta.getStage(variables, connection(true)));
  }

  @Test
  void qualifiedTableNameSkipsThePreferredSchema() {
    SnowflakeBulkLoaderMeta meta = tableStageMeta(null, "myschema.my_table");
    DatabaseMeta databaseMeta = connection(false);
    databaseMeta.setPreferredSchemaName("staging");
    Variables variables = new Variables();

    assertEquals("myschema.my_table", meta.getSchemaTable(variables, databaseMeta));
    assertEquals("@myschema.%my_table", meta.getStage(variables, databaseMeta));
  }

  @Test
  void targetSchemaAndTableForTruncate() {
    Variables variables = new Variables();
    assertArrayEquals(
        new String[] {"myschema", "my_table"},
        tableStageMeta(null, "myschema.my_table").getTargetSchemaAndTable(variables));
    assertArrayEquals(
        new String[] {"s", "a.b"}, tableStageMeta("s", "a.b").getTargetSchemaAndTable(variables));
    assertArrayEquals(
        new String[] {null, "\"my.table\""},
        tableStageMeta(null, "\"my.table\"").getTargetSchemaAndTable(variables));
  }
}
