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

package org.apache.hop.databases.postgresql;

import static org.apache.hop.junit.database.TypeRuleFixture.column;
import static org.apache.hop.junit.database.TypeRuleFixture.meta;
import static org.apache.hop.junit.database.TypeRuleFixture.numericColumn;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Types;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.types.DatabaseTypeMapper;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The numeric rules that used to be isPostgresVariant() branches in core, and unbounded text. */
class PostgreSqlTypeRulesTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  private IValueMeta map(int sqlType, String typeName, int precision, int scale) throws Exception {
    return DatabaseTypeMapper.getValueMeta(
        new Variables(),
        meta(new PostgreSqlDatabaseMeta()),
        numericColumn(sqlType, typeName, precision, scale),
        false,
        false);
  }

  @Test
  void aDoublePrecisionColumnReportsNoUsableSize() throws Exception {
    // The driver reports 17 significant digits and 17 decimals for float8: the widest a double
    // can hold, not a declared size.
    IValueMeta valueMeta = map(Types.DOUBLE, "float8", 17, 17);

    assertTrue(valueMeta.isNumber());
    assertEquals(-1, valueMeta.getLength());
    assertEquals(-1, valueMeta.getPrecision());
  }

  @Test
  void anUndefinedNumericMeansArbitraryPrecision() throws Exception {
    IValueMeta valueMeta = map(Types.NUMERIC, "numeric", 0, 0);

    assertTrue(valueMeta.isBigNumber());
    assertEquals(-1, valueMeta.getLength());
  }

  @Test
  void asizedNumericIsUnaffected() throws Exception {
    IValueMeta valueMeta = map(Types.NUMERIC, "numeric", 10, 2);

    assertTrue(valueMeta.isNumber());
    // Hop length is the total number of significant digits, the same as the database precision.
    assertEquals(10, valueMeta.getLength());
    assertEquals(2, valueMeta.getPrecision());
  }

  @Test
  void aScaledNumericRoundTripsAsTheSameDeclaration() throws Exception {
    assertEquals("NUMERIC(5, 2)", roundTrip(Types.NUMERIC, "numeric", 5, 2));
    assertEquals("NUMERIC(24, 15)", roundTrip(Types.DECIMAL, "numeric", 24, 15));
    assertEquals("NUMERIC(16, 1)", roundTrip(Types.NUMERIC, "numeric", 16, 1));
  }

  private String roundTrip(int sqlType, String typeName, int precision, int scale)
      throws Exception {
    PostgreSqlDatabaseMeta dialect = new PostgreSqlDatabaseMeta();
    IValueMeta valueMeta = map(sqlType, typeName, precision, scale);
    return dialect.getFieldDefinition(valueMeta, null, null, false, false, false);
  }

  private IValueMeta mapText(int sqlType, String typeName, int displaySize, boolean lazy)
      throws Exception {
    return DatabaseTypeMapper.getValueMeta(
        new Variables(),
        meta(new PostgreSqlDatabaseMeta()),
        column(sqlType, typeName, displaySize, displaySize),
        false,
        lazy);
  }

  /**
   * text has no declared size, and the driver reports its unknownLength, Integer.MAX_VALUE. Taken
   * as a width, Text file output padded every value to it and failed with "Requested array size
   * exceeds VM limit". Issue #9928.
   */
  @Test
  void anUnboundedTextColumnHasNoLength() throws Exception {
    for (String typeName : new String[] {"text", "varchar"}) {
      IValueMeta valueMeta = mapText(Types.VARCHAR, typeName, Integer.MAX_VALUE, false);

      assertTrue(valueMeta.isString(), typeName);
      assertEquals(-1, valueMeta.getLength(), typeName);
      assertEquals(-1, valueMeta.getPrecision(), typeName);
      // What the driver reported is still there for anyone who needs it.
      assertEquals(typeName, valueMeta.getOriginalColumnTypeName(), typeName);
      assertEquals(Integer.MAX_VALUE, valueMeta.getOriginalPrecision(), typeName);
    }
  }

  @Test
  void anUnboundedBlankPaddedCharacterColumnHasNoLength() throws Exception {
    IValueMeta valueMeta = mapText(Types.CHAR, "bpchar", Integer.MAX_VALUE, false);

    assertTrue(valueMeta.isString());
    assertEquals(-1, valueMeta.getLength());
  }

  /** The driver's unknownLength connection property changes what it reports. */
  @Test
  void anyReportedSizeBeyondTheLargestDeclarableOneIsUnbounded() throws Exception {
    assertEquals(-1, mapText(Types.VARCHAR, "text", 10_485_761, false).getLength());
  }

  @Test
  void aDeclaredSizeIsKept() throws Exception {
    assertEquals(10, mapText(Types.VARCHAR, "varchar", 10, false).getLength());
    assertEquals(3, mapText(Types.CHAR, "bpchar", 3, false).getLength());
    assertEquals(10_485_760, mapText(Types.VARCHAR, "varchar", 10_485_760, false).getLength());
  }

  @Test
  void anUnboundedTextColumnIsWrittenAsText() throws Exception {
    IValueMeta valueMeta = mapText(Types.VARCHAR, "text", Integer.MAX_VALUE, false);

    assertEquals(
        "TEXT",
        new PostgreSqlDatabaseMeta()
            .getFieldDefinition(valueMeta, null, null, false, false, false));
  }

  /** A dialect rule claims the column, but the caller still decides how it is stored. */
  @Test
  void anUnboundedTextColumnKeepsLazyConversion() throws Exception {
    IValueMeta valueMeta = mapText(Types.VARCHAR, "text", Integer.MAX_VALUE, true);

    assertEquals(IValueMeta.STORAGE_TYPE_BINARY_STRING, valueMeta.getStorageType());
    assertTrue(valueMeta.getStorageMetadata().isString());
    assertEquals(-1, valueMeta.getLength());
  }

  /**
   * An address is Types.OTHER, which the standard mapping takes as a string. The dialect has to
   * name it, or the value type Hop has for addresses never sees the column.
   */
  @Test
  void anAddressColumnIsReadAsAnInternetAddress() throws Exception {
    IValueMeta valueMeta = map(Types.OTHER, "inet", 0, 0);

    assertEquals(IValueMeta.TYPE_INET, valueMeta.getType());
    assertEquals(-1, valueMeta.getLength());
    assertEquals(-1, valueMeta.getPrecision());
  }
}
