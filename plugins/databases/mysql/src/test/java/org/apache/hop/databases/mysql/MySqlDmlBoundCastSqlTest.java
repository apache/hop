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

package org.apache.hop.databases.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlOperation;
import org.apache.hop.core.database.dml.DmlPlan;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatementBuilder;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Bytes in the derived table of a multi-row UPDATE are cast to {@code BINARY}: a server-prepared
 * {@code ?} there is text in the connection's character set, and bytes that aren't valid in it fail
 * the statement (see {@code MySqlDmlIT}). Nothing else is cast.
 */
class MySqlDmlBoundCastSqlTest {

  private static final MySqlDatabaseMeta DIALECT = new MySqlDatabaseMeta();

  @BeforeAll
  static void init() throws HopException {
    HopClientEnvironment.init();
  }

  private static DatabaseMeta databaseMeta() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new MySqlDatabaseMeta());
    return databaseMeta;
  }

  /** ID and BK are the keys, V and J the updated columns; BK and V are bound as bytes. */
  private static IRowMeta bindRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("ID"));
    rowMeta.addValueMeta(new ValueMetaBinary("BK"));
    rowMeta.addValueMeta(new ValueMetaBinary("V"));
    rowMeta.addValueMeta(new ValueMetaString("J"));
    return rowMeta;
  }

  private static String sql(DmlSpec spec, int rows) throws HopDatabaseException {
    DmlSyntax syntax = DIALECT.getDmlSyntax();
    return DmlStatementBuilder.build(
            databaseMeta(), DmlPlan.multiRow(spec.getOperation(), syntax, rows, null), spec, rows)
        .getSql();
  }

  @Test
  void bytesAndTemporalValuesGetACast() {
    assertEquals("BINARY", DIALECT.getDmlBoundParameterCastType(new ValueMetaBinary("b")));
    assertEquals("DATETIME(6)", DIALECT.getDmlBoundParameterCastType(new ValueMetaDate("d")));
    assertEquals("DATETIME(6)", DIALECT.getDmlBoundParameterCastType(new ValueMetaTimestamp("t")));
    assertNull(DIALECT.getDmlBoundParameterCastType(new ValueMetaString("s")));
    assertNull(DIALECT.getDmlBoundParameterCastType(new ValueMetaInteger("i")));
    assertNull(DIALECT.getDmlBoundParameterCastType(null));
  }

  @Test
  void bytesInTheDerivedTableOfAnUpdateAreCastToBinary() throws HopDatabaseException {
    DmlSpec spec =
        DmlSpec.update(
                "DML_BYTES",
                List.of(DmlColumn.of("ID"), DmlColumn.of("BK")),
                List.of(DmlColumn.of("V"), DmlColumn.of("J")))
            .withParametersCastAsBound(DIALECT, bindRowMeta());

    String sql = sql(spec, 2);

    assertEquals(
        "UPDATE DML_BYTES AS t INNER JOIN (SELECT ? AS ID, CAST(? AS BINARY) AS BK,"
            + " CAST(? AS BINARY) AS V, ? AS J"
            + " UNION ALL SELECT ?, CAST(? AS BINARY), CAST(? AS BINARY), ?) s"
            + " ON t.ID = s.ID AND t.BK = s.BK SET t.V = s.V, t.J = s.J",
        sql);
  }

  @Test
  void theUpdateOfOneRowIsLeftAlone() throws HopDatabaseException {
    DmlSpec plain =
        DmlSpec.update(
            "DML_BYTES",
            List.of(DmlColumn.of("ID"), DmlColumn.of("BK")),
            List.of(DmlColumn.of("V"), DmlColumn.of("J")));
    DmlSpec cast = plain.withParametersCastAsBound(DIALECT, bindRowMeta());

    assertEquals(sql(plain, 1), sql(cast, 1));
    assertFalse(sql(cast, 1).contains("CAST"), sql(cast, 1));
  }

  @Test
  void insertsAndDeletesTakeTheTypeFromTheColumn() throws HopDatabaseException {
    IRowMeta keys = new RowMeta();
    keys.addValueMeta(new ValueMetaInteger("ID"));
    keys.addValueMeta(new ValueMetaBinary("BK"));
    DmlSpec delete =
        DmlSpec.delete("DML_BYTES", List.of(DmlColumn.of("ID"), DmlColumn.of("BK")))
            .withParametersCastAsBound(DIALECT, keys);
    assertFalse(sql(delete, 2).contains("CAST"), sql(delete, 2));

    IRowMeta values = new RowMeta();
    values.addValueMeta(new ValueMetaInteger("ID"));
    values.addValueMeta(new ValueMetaBinary("V"));
    DmlSpec insert =
        DmlSpec.insert("DML_BYTES", List.of(DmlColumn.of("ID"), DmlColumn.of("V")))
            .withParametersCastAsBound(DIALECT, values);
    assertEquals(DmlOperation.INSERT, insert.getOperation());
    assertFalse(sql(insert, 2).contains("CAST"), sql(insert, 2));
  }

  @Test
  void withoutBytesTheSpecIsKept() throws HopDatabaseException {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("ID"));
    rowMeta.addValueMeta(new ValueMetaString("J"));
    DmlSpec spec =
        DmlSpec.update("DML_BYTES", List.of(DmlColumn.of("ID")), List.of(DmlColumn.of("J")));

    assertSame(spec, spec.withParametersCastAsBound(DIALECT, rowMeta));
    assertSame(spec, spec.withParametersCastAsBound(DIALECT, null));
  }
}
