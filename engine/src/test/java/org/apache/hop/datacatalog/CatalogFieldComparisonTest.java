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

package org.apache.hop.datacatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNone;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.datacatalog.CatalogFieldComparison.Difference;
import org.apache.hop.datacatalog.ISchemaCapability.CatalogField;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;
import org.junit.jupiter.api.Test;

/** The fields a transform declares against the fields a data catalog has. */
class CatalogFieldComparisonTest {

  private static final DatasetRef FILE = DatasetRef.of("file", "/data/customers.csv");

  private static CatalogField field(String name, String nativeType, String type) {
    return new CatalogField(name, nativeType, type, null, Set.of(), Set.of());
  }

  private static IRowMeta fields(org.apache.hop.core.row.IValueMeta... valueMetas) {
    IRowMeta rowMeta = new RowMeta();
    for (org.apache.hop.core.row.IValueMeta valueMeta : valueMetas) {
      rowMeta.addValueMeta(valueMeta);
    }
    return rowMeta;
  }

  @Test
  void theSameFieldsWithTheSameKindOfTypeMatch() {
    DeclaredDataset declared =
        new DeclaredDataset(
            FILE, true, fields(new ValueMetaInteger("id"), new ValueMetaDate("Created")), true);

    Difference difference =
        CatalogFieldComparison.compare(
            declared,
            List.of(field("ID", "bigint", "NUMBER"), field("created", "timestamp", "TIME")));

    assertTrue(difference.isEmpty(), difference.toString());
  }

  @Test
  void aMissingFieldAndAnotherKindOfTypeAreIncompatibleAnExtraFieldIsNot() {
    DeclaredDataset declared =
        new DeclaredDataset(
            FILE, true, fields(new ValueMetaInteger("id"), new ValueMetaString("name")), true);

    Difference difference =
        CatalogFieldComparison.compare(
            declared,
            List.of(field("id", "varchar(20)", "STRING"), field("email", "varchar(80)", "STRING")));

    assertFalse(difference.isCompatible());
    assertEquals(List.of("name"), difference.missing());
    assertEquals(List.of("id (Integer, varchar(20))"), difference.changedType());
    assertEquals(List.of("email"), difference.extra());
  }

  @Test
  void aStringReadsAnyTypeButIsAnotherTypeWhenWritten() {
    List<CatalogField> catalog = List.of(field("id", "int", "NUMBER"));
    IRowMeta asString = fields(new ValueMetaString("id"));

    assertTrue(
        CatalogFieldComparison.compare(new DeclaredDataset(FILE, true, asString, true), catalog)
            .isEmpty());
    assertEquals(
        List.of("id (String, int)"),
        CatalogFieldComparison.compare(new DeclaredDataset(FILE, false, asString, true), catalog)
            .changedType());
  }

  @Test
  void aTypeOneSideDoesNotTellIsNotCompared() {
    DeclaredDataset declared =
        new DeclaredDataset(
            FILE, false, fields(new ValueMetaNone("id"), new ValueMetaInteger("code")), true);

    Difference difference =
        CatalogFieldComparison.compare(
            declared, List.of(field("id", "int", "NUMBER"), field("code", "geometry", "UNION")));

    assertTrue(difference.isEmpty(), difference.toString());
  }

  @Test
  void theColumnsATableWritesAreOnlyComparedByName() {
    // A Table output writes some of the columns of a table, and its declaration has no types
    DeclaredDataset declared =
        new DeclaredDataset(
            DatasetRef.of("postgres://db:5432", "sales.public.orders"),
            false,
            fields(new ValueMetaString("id"), new ValueMetaString("total")),
            false);

    Difference difference =
        CatalogFieldComparison.compare(
            declared, List.of(field("id", "int", "NUMBER"), field("created", "date", "DATE")));

    assertEquals(List.of("total"), difference.missing());
    assertTrue(difference.changedType().isEmpty());
    assertTrue(difference.extra().isEmpty());
  }

  @Test
  void theFieldsNestedInAnotherOneAreNotExtra() {
    DeclaredDataset declared =
        new DeclaredDataset(FILE, true, fields(new ValueMetaString("address")), true);

    Difference difference =
        CatalogFieldComparison.compare(
            declared,
            List.of(
                field("address", null, "STRUCT"),
                field("address.city", null, "STRING"),
                field("address.zip", null, "STRING")));

    assertTrue(difference.isEmpty(), difference.toString());
  }

  @Test
  void aDatasetWithoutDeclaredFieldsHasNoDifference() {
    Difference difference =
        CatalogFieldComparison.compare(
            new DeclaredDataset(FILE, true, null, false), List.of(field("id", "int", "NUMBER")));

    assertTrue(difference.isEmpty());
  }
}
