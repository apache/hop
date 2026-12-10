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

package org.apache.hop.datacatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;
import org.apache.hop.datacatalog.PipelineDatasets.TouchedDataset;
import org.apache.hop.lineage.LineageSqlTables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.api.RelationalLineage;
import org.apache.hop.lineage.model.DatasetIoOperation;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.lineage.model.RelationalTable;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The datasets a pipeline declares, named for a catalog. */
class PipelineDatasetsTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  private static TransformMeta transform(String name, IDeclaresLineage.Declaration... declared) {
    ITransformMeta meta =
        mock(ITransformMeta.class, withSettings().extraInterfaces(IDeclaresLineage.class));
    when(((IDeclaresLineage) meta).declaredLineage(any(), any())).thenReturn(List.of(declared));
    TransformMeta transformMeta = new TransformMeta(name, name, meta);
    transformMeta.setTransformPluginId("Fake");
    return transformMeta;
  }

  /** A transform that declares the table it writes, as Table output does. */
  @RelationalLineage(operation = RelationalIoOperation.WRITE)
  static class TableWriteMeta extends BaseTransformMeta<ITransform, ITransformData> {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    String connection = "sales";

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
    String table = "orders";
  }

  /** One column of a Table output's field mapping. */
  public static class ColumnPair {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_COLUMN)
    String column;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.STREAM_FIELD)
    String stream;

    ColumnPair(String column, String stream) {
      this.column = column;
      this.stream = stream;
    }
  }

  /** A transform that declares the table it writes and the columns it writes, as Table output. */
  @RelationalLineage(operation = RelationalIoOperation.WRITE)
  static class MappedTableWriteMeta extends TableWriteMeta {
    @HopMetadataProperty List<ColumnPair> fields = new ArrayList<>();
  }

  private static FileIoTabularColumn column(String name, String type) {
    return new FileIoTabularColumn(name, type, -1, -1, null, null, false);
  }

  private static DatabaseMeta postgres() {
    DatabaseMeta db = mock(DatabaseMeta.class);
    when(db.getName()).thenReturn("sales");
    when(db.getPluginId()).thenReturn("POSTGRESQL");
    when(db.getHostname()).thenReturn("db.example.com");
    when(db.getPort()).thenReturn("5432");
    when(db.getDefaultDatabasePort()).thenReturn(5432);
    when(db.getDatabaseName()).thenReturn("sales");
    when(db.getPreferredSchemaName()).thenReturn("public");
    return db;
  }

  @Test
  void eachFileAndTableOnceWithTheTransformsThatReadAndWriteIt() {
    IVariables variables = new Variables();
    variables.setVariable("OUT", "/data/out");
    PipelineMeta meta = spy(new PipelineMeta());
    meta.setName("orders");
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    meta.addTransform(
        transform(
            "Read",
            new IDeclaresLineage.DeclaredFile(FileIoOperation.READ, "/data/in.csv", null),
            new IDeclaresLineage.DeclaredSql(
                RelationalIoOperation.READ, "sales", "SELECT id FROM orders")));
    meta.addTransform(
        transform(
            "Write",
            new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, "${OUT}/orders.csv", null)));
    TransformMeta load = new TransformMeta("Load", new TableWriteMeta());
    load.setTransformPluginId("TableOutput");
    meta.addTransform(load);
    meta.addTransform(
        transform(
            "Check",
            new IDeclaresLineage.DeclaredFile(FileIoOperation.READ, "${OUT}/orders.csv", null),
            new IDeclaresLineage.DeclaredSql(
                RelationalIoOperation.READ, "no such connection", "SELECT 1")));

    List<TouchedDataset> datasets = PipelineDatasets.of(meta, variables);

    // The tables in SQL are only known once the SQL is parsed, which needs a registered parser
    assertEquals(3, datasets.size(), datasets.toString());
    assertEquals(DatasetRef.of("file", "/data/in.csv"), datasets.get(0).dataset());
    assertEquals(Set.of("Read"), datasets.get(0).readBy());
    TouchedDataset orders = datasets.get(1);
    assertEquals(DatasetRef.of("file", "/data/out/orders.csv"), orders.dataset());
    assertEquals(Set.of("Write"), orders.writtenBy());
    assertEquals(Set.of("Check"), orders.readBy());
    assertEquals(
        DatasetRef.of("postgres://db.example.com:5432", "sales.public.orders"),
        datasets.get(2).dataset());
    assertEquals(Set.of("Load"), datasets.get(2).writtenBy());
  }

  @Test
  void theTablesInSqlAreFoundWithTheRegisteredParser() {
    PipelineMeta meta = spy(new PipelineMeta());
    meta.setName("orders");
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    meta.addTransform(
        transform(
            "Read",
            new IDeclaresLineage.DeclaredSql(
                RelationalIoOperation.READ, "sales", "SELECT id FROM orders")));
    LineageSqlTables.register(
        (sql, namespace) ->
            "SELECT id FROM orders".equals(sql)
                    && "postgres://db.example.com:5432".equals(namespace)
                ? new LineageSqlTables.Tables(
                    List.of(new RelationalTable(null, null, "orders")), List.of())
                : LineageSqlTables.Tables.EMPTY);
    try {
      List<TouchedDataset> datasets = PipelineDatasets.of(meta, new Variables());

      assertEquals(1, datasets.size(), datasets.toString());
      assertEquals(
          DatasetRef.of("postgres://db.example.com:5432", "sales.public.orders"),
          datasets.get(0).dataset());
      assertEquals(Set.of("Read"), datasets.get(0).readBy());
    } finally {
      LineageSqlTables.register(null);
    }
  }

  @Test
  void topicsAndOtherDatasetsAreListedByTheirNamespaceAndName() {
    PipelineMeta meta = new PipelineMeta();
    meta.addTransform(
        transform(
            "Consume",
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.READ, "kafka://broker:9092", "orders")));
    meta.addTransform(
        transform(
            "Store",
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.WRITE, "bigquery", "proj.sales.orders")));

    List<TouchedDataset> datasets = PipelineDatasets.of(meta, new Variables());

    assertEquals(2, datasets.size(), datasets.toString());
    assertEquals(DatasetRef.of("kafka://broker:9092", "orders"), datasets.get(0).dataset());
    assertEquals(Set.of("Consume"), datasets.get(0).readBy());
    assertEquals(DatasetRef.of("bigquery", "proj.sales.orders"), datasets.get(1).dataset());
    assertEquals(Set.of("Store"), datasets.get(1).writtenBy());
  }

  @Test
  void eachTransformDeclaresTheFieldsOfItsFilesAndTheColumnsItWrites() {
    PipelineMeta meta = spy(new PipelineMeta());
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    TransformMeta read =
        transform(
            "Read",
            new IDeclaresLineage.DeclaredFile(
                FileIoOperation.READ,
                "/data/in.csv",
                new FileIoContentSchema(
                    "csv", List.of(column("id", "Integer"), column("name", "String")), List.of())),
            new IDeclaresLineage.DeclaredFile(FileIoOperation.READ, "/data/other.csv", null));
    meta.addTransform(read);
    MappedTableWriteMeta writeMeta = new MappedTableWriteMeta();
    writeMeta.fields.add(new ColumnPair("ID", "id"));
    writeMeta.fields.add(new ColumnPair("CUSTOMER_NAME", "name"));
    TransformMeta load = new TransformMeta("Load", writeMeta);
    load.setTransformPluginId("TableOutput");
    meta.addTransform(load);
    TransformMeta loadAll = new TransformMeta("Load all", new TableWriteMeta());
    loadAll.setTransformPluginId("TableOutput");
    meta.addTransform(loadAll);

    List<DeclaredDataset> fromFiles = PipelineDatasets.declaredBy(meta, read, new Variables());
    List<DeclaredDataset> fromTable = PipelineDatasets.declaredBy(meta, load, new Variables());
    List<DeclaredDataset> fromWholeRow =
        PipelineDatasets.declaredBy(meta, loadAll, new Variables());

    assertEquals(2, fromFiles.size(), fromFiles.toString());
    DeclaredDataset file = fromFiles.get(0);
    assertEquals(DatasetRef.of("file", "/data/in.csv"), file.dataset());
    assertTrue(file.read());
    assertTrue(file.wholeLayout());
    IRowMeta fields = file.fields();
    assertEquals(List.of("id", "name"), List.of(fields.getFieldNames()));
    assertEquals(IValueMeta.TYPE_INTEGER, fields.getValueMeta(0).getType());
    assertEquals(IValueMeta.TYPE_STRING, fields.getValueMeta(1).getType());
    // A file without a declared layout has no fields to compare
    assertNull(fromFiles.get(1).fields());

    assertEquals(1, fromTable.size(), fromTable.toString());
    DeclaredDataset table = fromTable.get(0);
    assertEquals(
        DatasetRef.of("postgres://db.example.com:5432", "sales.public.orders"), table.dataset());
    assertFalse(table.read());
    assertFalse(table.wholeLayout());
    assertEquals(List.of("ID", "CUSTOMER_NAME"), List.of(table.fields().getFieldNames()));

    // Writing the whole incoming row names no columns without asking the transforms upstream
    assertEquals(1, fromWholeRow.size());
    assertNull(fromWholeRow.get(0).fields());
  }

  /**
   * A Table output that declares the typed layout of its table itself, as with a schema definition.
   */
  @RelationalLineage(operation = RelationalIoOperation.WRITE)
  static class SelfDeclaringTableWriteMeta extends MappedTableWriteMeta
      implements IDeclaresDatasetFields {
    IDeclaresDatasetFields.DeclaredFields declared;
    boolean fail;

    @Override
    public IDeclaresDatasetFields.DeclaredFields declaredFields(
        PipelineMeta pipelineMeta, IVariables variables) {
      if (fail) {
        throw new IllegalStateException("no metadata");
      }
      return declared;
    }
  }

  private static IRowMeta layout() {
    IRowMeta layout = new RowMeta();
    layout.addValueMeta(new ValueMetaInteger("ID"));
    layout.addValueMeta(new ValueMetaString("CUSTOMER_NAME"));
    return layout;
  }

  private static TransformMeta selfDeclaringLoad(
      PipelineMeta meta, SelfDeclaringTableWriteMeta writeMeta) {
    writeMeta.fields.add(new ColumnPair("ID", "id"));
    TransformMeta load = new TransformMeta("Load", writeMeta);
    load.setTransformPluginId("TableOutput");
    meta.addTransform(load);
    return load;
  }

  @Test
  void fieldsATransformDeclaresItselfReplaceTheFieldsOfItsTable() {
    PipelineMeta meta = spy(new PipelineMeta());
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    SelfDeclaringTableWriteMeta writeMeta = new SelfDeclaringTableWriteMeta();
    writeMeta.declared = new IDeclaresDatasetFields.DeclaredFields(false, layout());
    TransformMeta load = selfDeclaringLoad(meta, writeMeta);

    List<DeclaredDataset> declared = PipelineDatasets.declaredBy(meta, load, new Variables());

    // The table is the one the transform writes, now with the typed layout
    assertEquals(1, declared.size(), declared.toString());
    assertEquals(
        DatasetRef.of("postgres://db.example.com:5432", "sales.public.orders"),
        declared.get(0).dataset());
    assertFalse(declared.get(0).read());
    assertTrue(declared.get(0).wholeLayout());
    assertEquals(List.of("ID", "CUSTOMER_NAME"), List.of(declared.get(0).fields().getFieldNames()));
    assertEquals(IValueMeta.TYPE_INTEGER, declared.get(0).fields().getValueMeta(0).getType());
  }

  @Test
  void fieldsForTheOtherDirectionChangeNothing() {
    PipelineMeta meta = spy(new PipelineMeta());
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    SelfDeclaringTableWriteMeta writeMeta = new SelfDeclaringTableWriteMeta();
    writeMeta.declared = new IDeclaresDatasetFields.DeclaredFields(true, layout());
    TransformMeta load = selfDeclaringLoad(meta, writeMeta);

    List<DeclaredDataset> declared = PipelineDatasets.declaredBy(meta, load, new Variables());

    assertEquals(1, declared.size(), declared.toString());
    assertFalse(declared.get(0).wholeLayout());
    assertEquals(List.of("ID"), List.of(declared.get(0).fields().getFieldNames()));
  }

  @Test
  void fieldsForSeveralTablesSuchAsAJoinAreNotUsed() {
    ITransformMeta joinMeta =
        mock(
            ITransformMeta.class,
            withSettings().extraInterfaces(IDeclaresLineage.class, IDeclaresDatasetFields.class));
    when(((IDeclaresLineage) joinMeta).declaredLineage(any(), any()))
        .thenReturn(
            List.of(
                new IDeclaresLineage.DeclaredDataset(
                    DatasetIoOperation.READ, "kafka://broker:9092", "orders"),
                new IDeclaresLineage.DeclaredDataset(
                    DatasetIoOperation.READ, "kafka://broker:9092", "customers")));
    when(((IDeclaresDatasetFields) joinMeta).declaredFields(any(), any()))
        .thenReturn(new IDeclaresDatasetFields.DeclaredFields(true, layout()));
    TransformMeta join = new TransformMeta("Join", "Join", joinMeta);
    join.setTransformPluginId("Fake");
    PipelineMeta meta = new PipelineMeta();
    meta.addTransform(join);

    List<DeclaredDataset> declared = PipelineDatasets.declaredBy(meta, join, new Variables());

    assertEquals(2, declared.size(), declared.toString());
    assertNull(declared.get(0).fields());
    assertNull(declared.get(1).fields());
  }

  @Test
  void aTransformThatFailsToDeclareItsFieldsKeepsWhatLineageSays() {
    PipelineMeta meta = spy(new PipelineMeta());
    doReturn(postgres()).when(meta).findDatabase(eq("sales"), any(IVariables.class));
    SelfDeclaringTableWriteMeta writeMeta = new SelfDeclaringTableWriteMeta();
    writeMeta.fail = true;
    TransformMeta load = selfDeclaringLoad(meta, writeMeta);

    List<DeclaredDataset> declared = PipelineDatasets.declaredBy(meta, load, new Variables());

    assertEquals(1, declared.size(), declared.toString());
    assertFalse(declared.get(0).wholeLayout());
    assertEquals(List.of("ID"), List.of(declared.get(0).fields().getFieldNames()));
  }

  @Test
  void aPipelineThatDeclaresNothingHasNoDatasets() {
    PipelineMeta meta = new PipelineMeta();
    meta.addTransform(transform("Nothing"));

    assertEquals(List.of(), PipelineDatasets.of(meta, new Variables()));
  }
}
