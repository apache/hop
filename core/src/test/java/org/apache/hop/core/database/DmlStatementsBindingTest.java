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

package org.apache.hop.core.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlOperation;
import org.apache.hop.core.database.dml.DmlPlan;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatements;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.types.DatabaseTypeRuleRegistry;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The statements of several rows bind every value through bindings resolved once for the row
 * layout, as {@link Database#setValues(IRowMeta, Object[], PreparedStatement)} does, not once per
 * value.
 */
class DmlStatementsBindingTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    DatabaseTypeRuleRegistry.clearCache();
  }

  @Test
  void bindingsAreResolvedOncePerLayoutNotPerValue() throws Exception {
    ValueBindingDirectionTest.CountingRule.reset(true);
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new ValueBindingDirectionTest.CountingBindingDialect());
    ILoggingObject log = mock(ILoggingObject.class);
    when(log.getLogLevel()).thenReturn(LogLevel.NOTHING);
    Database database = new Database(log, new Variables(), databaseMeta);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("S"));
    rowMeta.addValueMeta(new ValueMetaInteger("I"));
    DmlSpec spec = DmlSpec.insert("T", List.of(DmlColumn.of("S"), DmlColumn.of("I")));
    DmlSyntax syntax = DmlSyntax.builder().insertForm(DmlSyntax.InsertForm.VALUES_LIST).build();
    DmlStatements statements =
        DmlStatements.of(
            database, DmlPlan.multiRow(DmlOperation.INSERT, syntax, null, 3, null), spec, rowMeta);

    PreparedStatement statement = mock(PreparedStatement.class);
    for (long execution = 0; execution < 4; execution++) {
      for (int row = 0; row < 3; row++) {
        statements.bind(statement, 3, row, new Object[] {"v" + row, execution * 10 + row});
      }
    }

    // One lookup per column, for 4 statements of 3 rows of 2 values.
    assertEquals(2, ValueBindingDirectionTest.CountingRule.lookups.get());
    assertEquals(12, ValueBindingDirectionTest.CountingRule.writes.get());
    verify(statement, times(4)).setObject(5, "v2");
    verify(statement).setLong(6, 32L);
  }
}
