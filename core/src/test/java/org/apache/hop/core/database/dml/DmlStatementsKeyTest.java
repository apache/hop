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

package org.apache.hop.core.database.dml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.ConcreteBaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The key {@link DmlStatements#keyOf} gives a bind row, which closes a chunk when a row with the
 * same key is already in it. Two keys the database finds equal must have the same key here, or an
 * UPDATE through a join applies one of the two rows, not the last one.
 */
class DmlStatementsKeyTest {

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
  }

  private static DmlStatements statements(IRowMeta bindRowMeta) throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new ConcreteBaseDatabaseMeta());
    DmlSyntax syntax = DmlSyntax.builder().updateForm(DmlSyntax.UpdateForm.FROM_SOURCE).build();
    DmlSpec spec =
        DmlSpec.update(
            "T", List.of(DmlColumn.of("K1"), DmlColumn.of("K2")), List.of(DmlColumn.of("V")));
    return new DmlStatements(
        databaseMeta,
        DmlPlan.multiRow(DmlOperation.UPDATE, syntax, 10, null),
        spec,
        null,
        (statement, parameterIndex, sourceIndex, value) -> {},
        bindRowMeta);
  }

  private static IRowMeta strings(boolean lazy) {
    IRowMeta rowMeta = new RowMeta();
    for (String name : List.of("K1", "K2", "V")) {
      ValueMetaString valueMeta = new ValueMetaString(name);
      if (lazy) {
        valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
        valueMeta.setStorageMetadata(new ValueMetaString(name));
      }
      rowMeta.addValueMeta(valueMeta);
    }
    return rowMeta;
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  /** An accent- and case-insensitive collation, MySQL's utf8mb4_0900_ai_ci for one. */
  @Test
  void accentsCaseAndTheSharpSAreFoldedAsACollationFoldsThem() throws Exception {
    DmlStatements statements = statements(strings(false));
    assertEquals(
        statements.keyOf(new Object[] {"Jose", "a", "first"}),
        statements.keyOf(new Object[] {"José", "A ", "second"}));
    assertEquals(
        statements.keyOf(new Object[] {"STRASSE", "a", "first"}),
        statements.keyOf(new Object[] {"straße", "a", "second"}));
    assertNotEquals(
        statements.keyOf(new Object[] {"Jose", "a", "first"}),
        statements.keyOf(new Object[] {"Josh", "a", "second"}));
  }

  /** Lazy values are read as text before they are compared, not as their bytes. */
  @Test
  void lazyValuesAreComparedAsTheirText() throws Exception {
    DmlStatements statements = statements(strings(true));
    assertEquals(
        statements.keyOf(new Object[] {bytes("ABC"), bytes("x"), bytes("first")}),
        statements.keyOf(new Object[] {bytes("abc "), bytes("X"), bytes("second")}));
    assertEquals(
        statements.keyOf(new Object[] {bytes("José"), bytes("x"), bytes("first")}),
        statements.keyOf(new Object[] {bytes("jose"), bytes("x"), bytes("second")}));
    assertNotEquals(
        statements.keyOf(new Object[] {bytes("abc"), bytes("x"), bytes("first")}),
        statements.keyOf(new Object[] {bytes("abd"), bytes("x"), bytes("second")}));
  }

  /** Without a bind row meta the values are compared as they are, folded the same way. */
  @Test
  void withoutABindRowMetaNormalValuesAreFoldedAsWell() throws Exception {
    DmlStatements statements = statements(null);
    assertEquals(
        statements.keyOf(new Object[] {"Jose", 1L, "first"}),
        statements.keyOf(new Object[] {"josé ", 1, "second"}));
  }
}
