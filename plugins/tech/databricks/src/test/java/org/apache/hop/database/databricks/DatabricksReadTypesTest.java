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
 *
 */

package org.apache.hop.database.databricks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.types.DatabaseColumn;
import org.apache.hop.core.database.types.DatabaseTypeMapper;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * How Databricks columns are read, with the metadata the Databricks JDBC driver reports for them.
 * The driver gives every STRING column the length 255 (its DefaultStringColumnLength), which Text
 * File Output used to pad every value to and cut longer values off at: issue #9863.
 */
class DatabricksReadTypesTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  /** The metadata the driver returns for one column, as DatabricksResultSetMetaData builds it. */
  private static ResultSetMetaData column(int sqlType, String typeName, int size, int scale)
      throws SQLException {
    ResultSetMetaData rm = mock(ResultSetMetaData.class);
    when(rm.getColumnName(1)).thenReturn("col");
    when(rm.getColumnLabel(1)).thenReturn("col");
    when(rm.getColumnType(1)).thenReturn(sqlType);
    when(rm.getColumnTypeName(1)).thenReturn(typeName);
    when(rm.getColumnDisplaySize(1)).thenReturn(size);
    when(rm.getPrecision(1)).thenReturn(size);
    when(rm.getScale(1)).thenReturn(scale);
    when(rm.isSigned(1)).thenReturn(true);
    return rm;
  }

  private static IValueMeta read(
      DatabricksDatabaseMeta nativeMeta, ResultSetMetaData rm, boolean lazyConversion)
      throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(nativeMeta);
    return DatabaseTypeMapper.getValueMeta(
        new Variables(), databaseMeta, DatabaseColumn.of(rm, 1, "col"), false, lazyConversion);
  }

  private static IValueMeta read(ResultSetMetaData rm) throws Exception {
    return read(new DatabricksDatabaseMeta(), rm, false);
  }

  @Test
  void stringColumnHasNoLength() throws Exception {
    IValueMeta v = read(column(Types.VARCHAR, "STRING", 255, 0));

    assertEquals(IValueMeta.TYPE_STRING, v.getType());
    assertEquals(-1, v.getLength());
  }

  @Test
  void stringColumnHasNoLengthWhenTheUrlSetsAnotherDefault() throws Exception {
    assertEquals(-1, read(column(Types.VARCHAR, "STRING", 1000, 0)).getLength());
  }

  @Test
  void lazyConversionKeepsBinaryStorageWithoutLength() throws Exception {
    IValueMeta v =
        read(new DatabricksDatabaseMeta(), column(Types.VARCHAR, "STRING", 255, 0), true);

    assertTrue(v.isStorageBinaryString());
    assertEquals(-1, v.getLength());
    assertEquals(-1, v.getStorageMetadata().getLength());
  }

  @Test
  void paddedOutputLeavesValuesAsTheyAre() throws Exception {
    IValueMeta v = read(column(Types.VARCHAR, "STRING", 255, 0));
    v.setOutputPaddingEnabled(true);

    String longer = "x".repeat(300);
    assertEquals("abc", v.getString("abc"));
    assertEquals("trailing  ", v.getString("trailing  "));
    assertEquals("ünïcödé 日本", v.getString("ünïcödé 日本"));
    assertEquals(longer, v.getString(longer));
  }

  @Test
  void otherColumnsKeepTheirLength() throws Exception {
    assertEquals(20, read(column(Types.VARCHAR, "VARCHAR", 20, 0)).getLength());
    assertEquals(IValueMeta.TYPE_INTEGER, read(column(Types.INTEGER, "INT", 10, 0)).getType());
  }

  @Test
  void timestampIsATimestampWithoutTheOption() throws Exception {
    // A connection written outside the dialog never stored "supports timestamp".
    IValueMeta v = read(column(Types.TIMESTAMP, "TIMESTAMP", 29, 9));

    assertEquals(IValueMeta.TYPE_TIMESTAMP, v.getType());
  }

  @Test
  void timestampIsADateWhenTheOptionIsTurnedOff() throws Exception {
    DatabricksDatabaseMeta nativeMeta = new DatabricksDatabaseMeta();
    nativeMeta.getAttributes().put(BaseDatabaseMeta.ATTRIBUTE_SUPPORTS_TIMESTAMP_DATA_TYPE, "N");

    IValueMeta v = read(nativeMeta, column(Types.TIMESTAMP, "TIMESTAMP", 29, 9), false);

    assertEquals(IValueMeta.TYPE_DATE, v.getType());
  }
}
