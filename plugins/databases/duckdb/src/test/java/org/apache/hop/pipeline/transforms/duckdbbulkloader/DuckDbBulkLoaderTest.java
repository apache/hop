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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The bulk loader in a running pipeline, against a DuckDB file. */
class DuckDbBulkLoaderTest {

  private static final String CONNECTION = "duckdb";

  @TempDir Path folder;

  private String file;

  /** The test's own view of the database, open while the pipeline writes to it. */
  private Connection check;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    if (registry.findPluginWithId(TransformPluginType.class, "DuckDbBulkLoader") == null) {
      registry.registerPluginClass(
          DuckDbBulkLoaderMeta.class.getName(), TransformPluginType.class, Transform.class);
    }
  }

  @BeforeEach
  void setUp() throws Exception {
    file = folder.resolve("load.duckdb").toString();
    check = DriverManager.getConnection("jdbc:duckdb:" + file);
    execute(
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, customer VARCHAR, amount DECIMAL(10,2),"
            + " loaded_by VARCHAR DEFAULT 'hop')");
  }

  @AfterEach
  void tearDown() throws Exception {
    check.close();
  }

  private void execute(String sql) throws Exception {
    try (Statement statement = check.createStatement()) {
      statement.execute(sql);
    }
  }

  private List<String> rows() throws Exception {
    List<String> rows = new ArrayList<>();
    try (PreparedStatement statement =
            check.prepareStatement(
                "SELECT id || '|' || coalesce(customer, '-') || '|' || coalesce(CAST(amount AS"
                    + " VARCHAR), '-') || '|' || loaded_by FROM sales ORDER BY id");
        ResultSet resultSet = statement.executeQuery()) {
      while (resultSet.next()) {
        rows.add(resultSet.getString(1));
      }
    }
    return rows;
  }

  private static IRowMeta inputRowMeta(String idName, String customerName, String amountName) {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger(idName));
    rowMeta.addValueMeta(new ValueMetaString(customerName));
    rowMeta.addValueMeta(new ValueMetaString(amountName));
    return rowMeta;
  }

  /** Runs injector into bulk loader with the rows, and returns the number of errors. */
  private Result run(DuckDbBulkLoaderMeta loader, IRowMeta rowMeta, List<Object[]> rows)
      throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setName(CONNECTION);
    databaseMeta.setIDatabase(new DuckDBDatabaseMeta());
    databaseMeta.setDBName(file);
    databaseMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("bulk load");
    pipelineMeta.setMetadataProvider(metadataProvider);
    TransformMeta injector = new TransformMeta("Injector", "input", new InjectorMeta());
    TransformMeta load = new TransformMeta("DuckDbBulkLoader", "load", loader);
    pipelineMeta.addTransform(injector);
    pipelineMeta.addTransform(load);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(injector, load));

    LocalPipelineEngine pipeline = new LocalPipelineEngine(pipelineMeta);
    pipeline.setMetadataProvider(metadataProvider);
    pipeline.prepareExecution();
    RowProducer producer = pipeline.addRowProducer("input", 0);
    pipeline.startThreads();
    for (Object[] row : rows) {
      producer.putRow(rowMeta, row);
    }
    producer.finished();
    pipeline.waitUntilFinished();
    return new Result(pipeline.getErrors(), pipeline.getTransform("load", 0).getLinesOutput());
  }

  private record Result(int errors, long linesOutput) {}

  private static DuckDbBulkLoaderMeta loader(String table) {
    DuckDbBulkLoaderMeta meta = new DuckDbBulkLoaderMeta();
    meta.setConnection(CONNECTION);
    meta.setTableName(table);
    return meta;
  }

  @Test
  void fieldsGoIntoTheColumnsWithTheirNamesAndTheRestGetsItsDefault() throws Exception {
    Result result =
        run(
            loader("SALES"),
            inputRowMeta("ID", "Customer", "amount"),
            List.of(
                new Object[] {1L, "Ann", "10.5"},
                new Object[] {2L, null, "0.255"},
                new Object[] {3L, "Cy", null}));

    assertEquals(0, result.errors());
    assertEquals(3, result.linesOutput());
    assertEquals(List.of("1|Ann|10.50|hop", "2|-|0.26|hop", "3|Cy|-|hop"), rows());
  }

  @Test
  void theFieldListMapsOtherNames() throws Exception {
    DuckDbBulkLoaderMeta meta = loader("sales");
    meta.getFields().add(new DuckDbBulkLoaderField("id", "order_id"));
    meta.getFields().add(new DuckDbBulkLoaderField("customer", "buyer"));
    meta.getFields().add(new DuckDbBulkLoaderField("loaded_by", "buyer"));

    Result result =
        run(
            meta,
            inputRowMeta("order_id", "buyer", "ignored"),
            List.of(new Object[][] {{7L, "Bo", "1"}}));

    assertEquals(0, result.errors());
    assertEquals(List.of("7|Bo|-|Bo"), rows());
  }

  @Test
  void truncateEmptiesTheTableFirst() throws Exception {
    execute("INSERT INTO sales (id, customer) VALUES (100, 'old')");
    DuckDbBulkLoaderMeta meta = loader("sales");
    meta.setTruncateTable(true);

    run(meta, inputRowMeta("id", "customer", "amount"), List.of(new Object[][] {{1L, "new", "1"}}));

    assertEquals(List.of("1|new|1.00|hop"), rows());
  }

  @Test
  void truncateEmptiesTheTableAlsoWithoutRows() throws Exception {
    execute("INSERT INTO sales (id, customer) VALUES (100, 'old')");
    DuckDbBulkLoaderMeta meta = loader("sales");
    meta.setTruncateTable(true);

    Result result = run(meta, inputRowMeta("id", "customer", "amount"), List.of());

    assertEquals(0, result.errors());
    assertEquals(List.of(), rows());
  }

  /**
   * All or nothing: a row that cannot be loaded fails the load, and the rows before it and the
   * truncate are rolled back with it.
   */
  @Test
  void aFailedLoadLeavesTheTableAsItWas() throws Exception {
    execute("INSERT INTO sales (id, customer) VALUES (100, 'old')");
    DuckDbBulkLoaderMeta meta = loader("sales");
    meta.setTruncateTable(true);

    Result result =
        run(
            meta,
            inputRowMeta("id", "customer", "amount"),
            List.of(
                new Object[] {1L, "Ann", "1"},
                new Object[] {2L, "Bo", "2"},
                new Object[] {3L, "Cy", "not a number"}));

    assertTrue(result.errors() > 0);
    assertEquals(List.of("100|old|-|hop"), rows());
  }

  /** A duplicate key is found when the appender writes its rows, still inside the transaction. */
  @Test
  void aConstraintViolationLeavesTheTableAsItWas() throws Exception {
    execute("INSERT INTO sales (id, customer) VALUES (100, 'old')");

    Result result =
        run(
            loader("sales"),
            inputRowMeta("id", "customer", "amount"),
            List.of(new Object[] {1L, "Ann", "1"}, new Object[] {100L, "dup", "2"}));

    assertTrue(result.errors() > 0);
    assertEquals(List.of("100|old|-|hop"), rows());
  }

  @Test
  void aTableThatDoesNotExistFailsTheLoad() throws Exception {
    Result result =
        run(
            loader("nowhere"),
            inputRowMeta("id", "customer", "amount"),
            List.of(new Object[][] {{1L, "Ann", "1"}}));

    assertTrue(result.errors() > 0);
  }

  @Test
  void aTableInAnotherSchema() throws Exception {
    execute("CREATE SCHEMA staging");
    execute("CREATE TABLE staging.events (id BIGINT, name VARCHAR)");
    DuckDbBulkLoaderMeta meta = loader("events");
    meta.setSchemaName("staging");

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    Result result = run(meta, rowMeta, List.of(new Object[][] {{1L, "start"}, {2L, "stop"}}));

    assertEquals(0, result.errors());
    try (PreparedStatement statement =
            check.prepareStatement("SELECT count(*) FROM staging.events");
        ResultSet resultSet = statement.executeQuery()) {
      resultSet.next();
      assertEquals(2, resultSet.getInt(1));
    }
  }

  @Test
  void manyRowsAreCountedExactly() throws Exception {
    execute("CREATE TABLE many (id BIGINT, label VARCHAR)");
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("label"));
    List<Object[]> rows = new ArrayList<>();
    for (long i = 0; i < 25_000; i++) {
      rows.add(new Object[] {i, "row " + i});
    }

    Result result = run(loader("many"), rowMeta, rows);

    assertEquals(0, result.errors());
    assertEquals(25_000, result.linesOutput());
    try (PreparedStatement statement =
            check.prepareStatement("SELECT count(*), sum(id) FROM many");
        ResultSet resultSet = statement.executeQuery()) {
      resultSet.next();
      assertEquals(25_000, resultSet.getLong(1));
      assertEquals(312_487_500L, resultSet.getLong(2));
    }
  }
}
