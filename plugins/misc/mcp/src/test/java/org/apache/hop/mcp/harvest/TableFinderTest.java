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

package org.apache.hop.mcp.harvest;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.LineageSqlTables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.api.RelationalLineage;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.lineage.model.RelationalTable;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.harvest.TableFinder.Use;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TableFinderTest {
  private static final String WAREHOUSE = "warehouse";
  private static final Pattern TABLE =
      Pattern.compile("\\b(FROM|JOIN|INTO|UPDATE)\\s+([\\w.]+)", Pattern.CASE_INSENSITIVE);

  private final IVariables variables = new Variables();
  private final MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();

  /** The namespaces the parser was given. */
  private final List<String> namespaces = new ArrayList<>();

  /** The settings that every one of these has. */
  @Getter
  @Setter
  public static class Settings {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    private String connection = WAREHOUSE;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SCHEMA)
    private String schemaName;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
    private String tableName;

    @HopMetadataProperty(
        key = "table_name_field",
        hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
    private String tableNameField;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SQL)
    private String sql;

    @HopMetadataProperty(key = "sql_from_file")
    private String sqlFromFile;
  }

  @RelationalLineage(
      operation = RelationalIoOperation.WRITE,
      tableNameFromFieldProperty = "tableNameField")
  public static class Loads extends Settings {}

  @RelationalLineage(operation = RelationalIoOperation.READ)
  public static class LooksUp extends Settings {}

  /** As the SQL action: it keeps the text and the file, and says which of them it runs. */
  @Getter
  @Setter
  public static class Runs extends Settings {
    @HopMetadataProperty(key = "sqlfromfile")
    private boolean fromFile;

    @HopMetadataProperty(key = "sqlfilename")
    private String filename;
  }

  /** As Evaluate rows number in a table: it counts the rows of a table or of its own SQL. */
  @Getter
  @Setter
  public static class Counts extends Settings {
    @HopMetadataProperty(key = "is_custom_sql")
    private boolean customSql;
  }

  /** As Truncate tables: it has a list of tables, or gets them in rows. */
  @Getter
  @Setter
  public static class Truncates {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    private String connection = WAREHOUSE;

    @HopMetadataProperty(key = "arg_from_previous")
    private boolean fromPrevious;

    @HopMetadataProperty(groupKey = "fields", key = "field")
    private List<Item> items = new ArrayList<>();
  }

  @Getter
  @Setter
  public static class Item {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
    private String name;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SCHEMA)
    private String schemaName;

    public Item() {}

    Item(String schemaName, String name) {
      this.schemaName = schemaName;
      this.name = name;
    }
  }

  /** As a Table input: it resolves the variables in its SQL. */
  public static class Queries extends Settings implements IDeclaresLineage {
    @Override
    public List<Declaration> declaredLineage(IVariables variables, IRowMeta inputRowMeta) {
      return List.of(
          new DeclaredSql(
              RelationalIoOperation.READ, getConnection(), variables.resolve(getSql())));
    }
  }

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws HopException {
    variables.setVariable("SCHEMA", "a-value");
    DatabaseMeta warehouse =
        new DatabaseMeta(WAREHOUSE, "SQLITE", "Native", "db.internal", "sales", "1", "sa", null);
    metadataProvider.getSerializer(DatabaseMeta.class).save(warehouse);
    LineageSqlTables.register(this::parse);
  }

  @AfterEach
  void tearDown() {
    LineageSqlTables.register(null);
  }

  private LineageSqlTables.Tables parse(String sql, String namespace) {
    namespaces.add(namespace);
    List<RelationalTable> inputs = new ArrayList<>();
    List<RelationalTable> outputs = new ArrayList<>();
    Matcher matcher = TABLE.matcher(sql);
    while (matcher.find()) {
      String[] parts = matcher.group(2).split("\\.");
      boolean reads = matcher.group(1).equalsIgnoreCase("FROM") || matcher.group(1).equals("JOIN");
      (reads ? inputs : outputs)
          .add(
              new RelationalTable(
                  null, parts.length > 1 ? parts[0] : null, parts[parts.length - 1]));
    }
    return new LineageSqlTables.Tables(inputs, outputs);
  }

  private Set<Use> find(Object settings) {
    return find("Test", settings);
  }

  private Set<Use> find(String pluginId, Object settings) {
    return new TableFinder(
            metadataProvider,
            variables,
            Map.of("${PROJECT_HOME}/load.sql", "INSERT INTO facts SELECT * FROM staged")::get)
        .find(pluginId, settings);
  }

  private static Use reads(String table) {
    return new Use(McpIds.EDGE_READS, WAREHOUSE, table);
  }

  private static Use writes(String table) {
    return new Use(McpIds.EDGE_WRITES, WAREHOUSE, table);
  }

  private static Use uses(String table) {
    return new Use(McpIds.EDGE_USES_TABLE, WAREHOUSE, table);
  }

  @Test
  void whatIsDeclaredForLineageIsReadOrWritten() {
    Loads loads = new Loads();
    loads.setSchemaName("${SCHEMA}");
    loads.setTableName("orders");
    // The value of a variable isn't harvested
    assertEquals(Set.of(writes("${SCHEMA}.orders")), find(loads));
    loads.setTableNameField("the_table");
    assertEquals(Set.of(writes("?")), find(loads));

    LooksUp looksUp = new LooksUp();
    looksUp.setTableName("customers");
    assertEquals(Set.of(reads("customers")), find(looksUp));
    looksUp.setTableName(null);
    assertEquals(Set.of(reads("?")), find(looksUp));
  }

  @Test
  void theTablesInSqlAreReadOrWritten() {
    Queries queries = new Queries();
    queries.setSql(
        "SELECT * FROM ${SCHEMA}.orders_${REGION} o JOIN customers c ON o.c = c.id"
            + " WHERE o.day = '${DAY}'");
    assertEquals(Set.of(reads("${SCHEMA}.orders_${REGION}"), reads("customers")), find(queries));

    Settings runs = new Settings();
    runs.setSql("INSERT INTO facts SELECT * FROM staged; UPDATE loads SET done = 1;");
    assertEquals(Set.of(reads("staged"), writes("facts"), writes("loads")), find(runs));
    // One statement that tells no table is enough for others to be possible
    runs.setSql("UPDATE loads SET done = 1; CALL refresh();");
    assertEquals(Set.of(writes("loads"), uses("?")), find(runs));
    assertEquals(Set.of("sqlite://db.internal:1"), Set.copyOf(namespaces));
  }

  @Test
  void theTablesInSqlAreFoundWithoutAParserToo() {
    LineageSqlTables.register(null);
    Queries queries = new Queries();
    queries.setSql("SELECT * FROM ${SCHEMA}.orders_${REGION}, customers");
    assertEquals(Set.of(reads("${SCHEMA}.orders_${REGION}"), reads("customers")), find(queries));
    // It writes to a table too, and doesn't tell which
    queries.setSql("INSERT INTO (SELECT * FROM staged) VALUES (1)");
    assertEquals(Set.of(reads("staged"), uses("?")), find(queries));
  }

  @Test
  void sqlInAFileOfTheProjectIsRead() {
    Queries queries = new Queries();
    queries.setSql("SELECT * FROM not_this");
    queries.setSqlFromFile("${PROJECT_HOME}/load.sql");
    assertEquals(Set.of(reads("staged"), writes("facts")), find(queries));
    queries.setSqlFromFile("/etc/other.sql");
    assertEquals(Set.of(uses("?")), find(queries));

    Runs runs = new Runs();
    runs.setSql("UPDATE loads SET done = 1");
    runs.setFilename("${PROJECT_HOME}/load.sql");
    assertEquals(Set.of(writes("loads")), find(runs));
    runs.setFromFile(true);
    assertEquals(Set.of(reads("staged"), writes("facts")), find(runs));
    runs.setFilename(null);
    assertEquals(Set.of(uses("?")), find(runs));
  }

  @Test
  void aTableThatIsOnlyNamedIsUsed() {
    Settings checks = new Settings();
    checks.setSchemaName("public");
    checks.setTableName("orders");
    assertEquals(Set.of(uses("public.orders")), find(checks));
    checks.setTableNameField("the_table");
    assertEquals(Set.of(uses("public.orders"), uses("?")), find(checks));
  }

  @Test
  void eachTableOfAListIsUsedWithItsOwnSchema() {
    Truncates truncates = new Truncates();
    assertEquals(Set.of(uses("?")), find(truncates));
    truncates.setItems(List.of(new Item("staging", "orders"), new Item(null, "customers")));
    assertEquals(Set.of(uses("staging.orders"), uses("customers")), find(truncates));
    truncates.setFromPrevious(true);
    assertEquals(Set.of(uses("?")), find(truncates));
  }

  @Test
  void anActionUsesItsTableOrItsOwnSql() {
    Counts counts = new Counts();
    counts.setTableName("orders");
    counts.setSql("SELECT * FROM customers");
    assertEquals(Set.of(uses("orders")), find(counts));
    counts.setCustomSql(true);
    assertEquals(Set.of(reads("customers")), find(counts));
  }

  @Test
  void whatDoesntTellItsTableUsesAnUnknownOne() {
    assertEquals(Set.of(uses("?")), find(new Settings()));
    Settings runs = new Settings();
    runs.setSql("CALL refresh()");
    assertEquals(Set.of(uses("?")), find(runs));
    // It only checks the connection
    assertEquals(Set.of(), find("CHECK_DB_CONNECTIONS", new Settings()));
    // No connection, no table
    runs.setConnection(null);
    assertEquals(Set.of(), find(runs));
  }

  @Test
  void aConnectionThatDoesntExistIsKeptAsItIsNamed() {
    Settings runs = new Settings();
    runs.setConnection("${CONNECTION}");
    runs.setSql("UPDATE loads SET done = 1");
    assertEquals(Set.of(new Use(McpIds.EDGE_WRITES, "${CONNECTION}", "loads")), find(runs));
    assertEquals(List.of(""), namespaces);
  }
}
