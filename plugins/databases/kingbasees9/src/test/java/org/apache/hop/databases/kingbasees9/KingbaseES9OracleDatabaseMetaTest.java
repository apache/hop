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
package org.apache.hop.databases.kingbasees9;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KingbaseES9OracleDatabaseMetaTest {

  private KingbaseES9OracleDatabaseMeta oracleMeta;

  @BeforeEach
  void setupBefore() {
    oracleMeta = new KingbaseES9OracleDatabaseMeta();
    oracleMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    oracleMeta.addDefaultOptions();
  }

  @Test
  void testConnectionSettingsAreSharedWithPostgreSqlMode() {
    assertArrayEquals(new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE}, oracleMeta.getAccessTypeList());
    assertEquals(54321, oracleMeta.getDefaultDatabasePort());
    assertEquals("com.kingbase8.Driver", oracleMeta.getDriverClass());
    assertEquals("jdbc:kingbase8://FOO:BAR/WIBBLE", oracleMeta.getURL("FOO", "BAR", "WIBBLE"));
  }

  @Test
  void testOracleDialect() {
    assertTrue(oracleMeta.isDefaultingToUppercase());
    assertEquals(" FETCH FIRST 5 ROWS ONLY", oracleMeta.getLimitClause(5));
    assertEquals("SELECT * FROM FOO WHERE 1=0", oracleMeta.getSqlQueryFields("FOO"));
    assertEquals("SELECT BAR FROM FOO WHERE 1=0", oracleMeta.getSqlQueryColumnFields("BAR", "FOO"));
  }

  @Test
  void testSequences() {
    assertEquals("SELECT FOO.nextval FROM DUAL", oracleMeta.getSqlNextSequenceValue("FOO"));
    assertEquals("SELECT FOO.currval FROM DUAL", oracleMeta.getSqlCurrentSequenceValue("FOO"));
    assertEquals("SELECT SEQUENCE_NAME FROM USER_SEQUENCES", oracleMeta.getSqlListOfSequences());
    assertEquals(
        "SELECT * FROM USER_SEQUENCES WHERE SEQUENCE_NAME = 'FOO'",
        oracleMeta.getSqlSequenceExists("foo"));
    assertEquals(
        "SELECT * FROM ALL_SEQUENCES WHERE SEQUENCE_NAME = 'FOO' AND SEQUENCE_OWNER = 'BAR'",
        oracleMeta.getSqlSequenceExists("bar.foo"));
  }

  @Test
  void testStoredProcedures() {
    assertEquals(
        "SELECT OBJECT_NAME FROM USER_OBJECTS "
            + "WHERE OBJECT_TYPE IN ('PROCEDURE', 'FUNCTION') "
            + "ORDER BY OBJECT_NAME",
        oracleMeta.getSqlListOfProcedures());
  }

  @Test
  void testFieldDefinition() {
    assertEquals(
        "FOO TIMESTAMP",
        oracleMeta.getFieldDefinition(new ValueMetaDate("FOO"), null, null, false, true, false));
    assertEquals(
        "FOO CHAR(1)",
        oracleMeta.getFieldDefinition(new ValueMetaBoolean("FOO"), null, null, false, true, false));
    assertEquals(
        "FOO INTEGER",
        oracleMeta.getFieldDefinition(new ValueMetaInteger("FOO"), null, null, false, true, false));
    assertEquals(
        "FOO NUMBER",
        oracleMeta.getFieldDefinition(new ValueMetaNumber("FOO"), null, null, false, true, false));

    ValueMetaString string = new ValueMetaString("FOO");
    string.setLength(1);
    assertEquals(
        "FOO CHAR(1)", oracleMeta.getFieldDefinition(string, null, null, false, true, false));
    string.setLength(0);
    assertEquals(
        "FOO VARCHAR2(2000)",
        oracleMeta.getFieldDefinition(string, null, null, false, true, false));
    string.setLength(100);
    assertEquals(
        "FOO VARCHAR2(100)", oracleMeta.getFieldDefinition(string, null, null, false, true, false));
    string.setLength(DatabaseMeta.CLOB_LENGTH);
    assertEquals("FOO CLOB", oracleMeta.getFieldDefinition(string, null, null, false, true, false));

    assertEquals(
        "FOO BLOB",
        oracleMeta.getFieldDefinition(new ValueMetaBinary("FOO"), null, null, false, true, false));
  }

  @Test
  void testOracleSpecificSettings() {
    assertEquals(2000, oracleMeta.getMaxVARCHARLength());
    assertEquals("'it''s'", oracleMeta.quoteSqlString("it's"));
  }
}
