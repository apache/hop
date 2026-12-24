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

package org.apache.hop.databases.iotdb;

import static org.apache.hop.junit.database.TypeRuleFixture.column;
import static org.apache.hop.junit.database.TypeRuleFixture.meta;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Types;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.types.DatabaseTypeMapper;
import org.apache.hop.core.database.types.IValueBinding;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class IoTDBTypeRulesTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  private IValueMeta map(int sqlType, String typeName, int precision, int displaySize)
      throws Exception {
    return DatabaseTypeMapper.getValueMeta(
        new Variables(),
        meta(new IoTDBDatabaseMeta()),
        column(sqlType, typeName, precision, displaySize),
        false,
        false);
  }

  @Test
  void readsTheTableModelTypes() throws Exception {
    assertTrue(map(Types.BOOLEAN, "BOOLEAN", 0, 0).isBoolean());
    assertTrue(map(Types.BIGINT, "INT64", 19, 19).isInteger());
    assertTrue(map(Types.DOUBLE, "DOUBLE", 17, 17).isNumber());
    assertTrue(map(Types.VARCHAR, "STRING", 100, 100).isString());
    assertTrue(map(Types.VARCHAR, "TEXT", Integer.MAX_VALUE, Integer.MAX_VALUE).isString());
    assertEquals(IValueMeta.TYPE_TIMESTAMP, map(Types.TIMESTAMP, "TIMESTAMP", 26, 26).getType());
    assertTrue(map(Types.DATE, "DATE", 10, 10).isDate());
    assertTrue(map(Types.BLOB, "BLOB", -1, -1).isBinary());
  }

  @Test
  void textDoesNotCarryTheDriversMaximumSize() throws Exception {
    assertEquals(-1, map(Types.VARCHAR, "TEXT", Integer.MAX_VALUE, Integer.MAX_VALUE).getLength());
  }

  @Test
  void writesTheTableModelTypes() throws Exception {
    IoTDBDatabaseMeta dialect = new IoTDBDatabaseMeta();
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(dialect);

    assertEquals(
        "INT64",
        databaseMeta.getFieldDefinition(
            new ValueMetaInteger("device_id"), null, null, false, false, false));
    assertEquals(
        "DOUBLE",
        databaseMeta.getFieldDefinition(
            new ValueMetaNumber("temperature"), null, null, false, false, false));
    assertEquals(
        "DOUBLE",
        databaseMeta.getFieldDefinition(
            new ValueMetaBigNumber("amount"), null, null, false, false, false));
    assertEquals(
        "TIMESTAMP",
        databaseMeta.getFieldDefinition(
            new ValueMetaDate("time"), null, null, false, false, false));
  }

  @Test
  void mapsBigNumberValuesToDouble() {
    IValueBinding binding =
        DatabaseTypeMapper.getBinding(new IoTDBDatabaseMeta(), new ValueMetaBigNumber("amount"));
    assertNotNull(binding);
  }
}
