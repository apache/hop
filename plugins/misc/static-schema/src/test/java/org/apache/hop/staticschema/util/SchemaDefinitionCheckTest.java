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

package org.apache.hop.staticschema.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SchemaDefinitionCheckTest {
  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static IRowMeta declared() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaDate("created"));
    return rowMeta;
  }

  @Test
  void matchingFieldsGiveOneOkRemark() {
    IRowMeta actual = new RowMeta();
    // Databases often return upper-case names: field names are compared like in a row
    actual.addValueMeta(new ValueMetaInteger("ID"));
    actual.addValueMeta(new ValueMetaString("NAME"));
    actual.addValueMeta(new ValueMetaDate("CREATED"));

    List<ICheckResult> remarks = new ArrayList<>();
    SchemaDefinitionCheck.addRemarks(remarks, null, "customers", "CUSTOMERS", declared(), actual);

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_OK, remarks.get(0).getType());
  }

  @Test
  void missingAndChangedFieldsAreErrorsAndExtraFieldsAWarning() {
    IRowMeta actual = new RowMeta();
    actual.addValueMeta(new ValueMetaString("id"));
    actual.addValueMeta(new ValueMetaString("name"));
    actual.addValueMeta(new ValueMetaString("email"));

    SchemaDefinitionCheck.Difference difference = SchemaDefinitionCheck.compare(declared(), actual);
    assertEquals(List.of("created"), difference.missing());
    assertEquals(1, difference.changedType().size());
    assertTrue(difference.changedType().get(0).startsWith("id: Integer"), difference.toString());
    assertEquals(List.of("email"), difference.extra());
    assertFalse(difference.isCompatible());

    List<ICheckResult> remarks = new ArrayList<>();
    SchemaDefinitionCheck.addRemarks(remarks, null, "customers", "CUSTOMERS", declared(), actual);
    assertEquals(3, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("created"), remarks.get(0).getText());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(1).getType());
    assertTrue(remarks.get(1).getText().contains("id"), remarks.get(1).getText());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(2).getType());
    assertTrue(remarks.get(2).getText().contains("email"), remarks.get(2).getText());
  }

  @Test
  void onlyExtraFieldsAreCompatible() {
    IRowMeta actual = declared();
    actual.addValueMeta(new ValueMetaString("email"));

    SchemaDefinitionCheck.Difference difference = SchemaDefinitionCheck.compare(declared(), actual);
    assertTrue(difference.isCompatible());

    List<ICheckResult> remarks = new ArrayList<>();
    SchemaDefinitionCheck.addRemarks(remarks, null, "customers", "CUSTOMERS", declared(), actual);
    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
  }
}
