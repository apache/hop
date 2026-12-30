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

package org.apache.hop.mcp.harvest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import org.junit.jupiter.api.Test;

class SqlTableScannerTest {

  private static void assertTables(Set<String> inputs, Set<String> outputs, String sql) {
    SqlTableScanner.Tables tables = SqlTableScanner.scan(sql, false);
    assertEquals(inputs, tables.inputs(), sql);
    assertEquals(outputs, tables.outputs(), sql);
  }

  private static void assertReads(String sql, String... tables) {
    assertTables(Set.of(tables), Set.of(), sql);
  }

  private static void assertWrites(String sql, String... tables) {
    assertTables(Set.of(), Set.of(tables), sql);
  }

  @Test
  void theTablesOfAQuery() {
    assertReads("select * from orders", "orders");
    assertReads("SELECT * FROM a, public.b AS x, c y WHERE a.id = x.id", "a", "public.b", "c");
    assertReads(
        "SELECT * FROM a LEFT JOIN b ON a.i = b.i CROSS JOIN c d JOIN e USING (i)",
        "a",
        "b",
        "c",
        "e");
    assertReads(
        "SELECT * FROM (SELECT * FROM a) x, b WHERE EXISTS (SELECT 1 FROM c) UNION SELECT * FROM d",
        "a",
        "b",
        "c",
        "d");
    assertReads("SELECT * FROM a WHERE d IN (SELECT d FROM b) ORDER BY 1 FOR UPDATE", "a", "b");
  }

  @Test
  void namesAreGivenWithoutQuotes() {
    assertReads(
        "SELECT * FROM \"My Schema\".\"Orders\", `b`.`c`, [d].[e f], w..g",
        "My Schema.Orders",
        "b.c",
        "d.e f",
        "w.g");
    assertReads("SELECT x[1] FROM a", "a");
  }

  @Test
  void theTablesOfAChange() {
    assertTables(
        Set.of("staged"), Set.of("facts"), "INSERT INTO facts (a, b) SELECT a, b FROM staged");
    assertWrites("INSERT INTO facts VALUES (1) ON DUPLICATE KEY UPDATE n = n + 1", "facts");
    assertWrites("UPDATE orders SET done = 1 WHERE id = 2", "orders");
    assertWrites("DELETE FROM orders WHERE id = 1", "orders");
    assertTables(
        Set.of("sales.orders", "old"),
        Set.of("sales.orders"),
        "DELETE o FROM sales.orders o JOIN old ON old.id = o.id");
    assertTables(
        Set.of("staged"),
        Set.of("facts"),
        "MERGE INTO facts f USING staged s ON f.i = s.i WHEN MATCHED THEN UPDATE SET f.a = s.a");
    assertTables(Set.of("staged"), Set.of("facts"), "CREATE TABLE facts AS SELECT * FROM staged");
    assertTables(
        Set.of("a"), Set.of("v"), "CREATE OR REPLACE TEMPORARY VIEW v AS (SELECT * FROM a)");
    assertWrites("TRUNCATE TABLE facts", "facts");
    assertWrites("DROP TABLE IF EXISTS public.facts", "public.facts");
    assertWrites("ALTER TABLE facts ADD x int", "facts");
    assertTables(Set.of("staged"), Set.of("facts"), "SELECT * INTO facts FROM staged");
    assertReads("BEGIN SELECT max(id) INTO newest FROM orders", "orders");
    assertWrites("CREATE TRIGGER t AFTER DELETE ON a BEGIN INSERT INTO log VALUES (1)", "log");
  }

  @Test
  void whatAWithClauseNamesIsNoTable() {
    assertReads(
        "WITH recent (id) AS (SELECT id FROM orders), late AS MATERIALIZED (SELECT * FROM recent)"
            + " SELECT * FROM late, Recent, customers",
        "orders",
        "customers");
  }

  @Test
  void notEveryFromNamesATable() {
    assertReads(
        "SELECT EXTRACT(YEAR FROM created), TRIM(BOTH ' ' FROM name), a IS DISTINCT FROM b"
            + " FROM orders, generate_series(1, 3) n",
        "orders");
    assertReads(
        "SELECT 'x FROM text', \"from\" -- FROM comment\n /* FROM another */ FROM orders",
        "orders");
    for (String sql :
        new String[] {
          "CALL refresh()", "EXECUTE IMMEDIATE x USING y", "SELECT 1", "SET x = 1", "", "FROM", "(("
        }) {
      assertTrue(SqlTableScanner.scan(sql, false).isEmpty(), sql);
    }
  }

  @Test
  void aBackslashInTextIsAnEscapeInSomeDatabases() {
    assertEquals(Set.of("a"), SqlTableScanner.scan("SELECT 'it\\'s from b' FROM a", true).inputs());
    assertEquals(Set.of("a"), SqlTableScanner.scan("SELECT 'C:\\' FROM a", false).inputs());
  }
}
