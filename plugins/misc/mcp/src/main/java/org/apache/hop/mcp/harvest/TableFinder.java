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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.SqlScriptParser;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.LineageMetadataWalker;
import org.apache.hop.lineage.LineageRelationalIdentity;
import org.apache.hop.lineage.LineageSqlTables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.lineage.model.RelationalTable;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataProperties;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker.StringProperty;
import org.apache.hop.metadata.util.ReflectionUtil;

/**
 * Finds the database tables a transform or action reads, writes or names: from what it declares for
 * lineage, from its other settings and from its SQL. Nothing runs, and no database is asked for
 * anything.
 *
 * <p>Hop itself doesn't parse SQL: the OpenLineage plugin does, see {@link LineageSqlTables}.
 * {@link SqlTableScanner} finds the tables when that isn't installed or can't read a statement.
 */
public final class TableFinder {

  /** Stands for the tables of a connection that can't be told, such as one that a field names. */
  public static final String UNKNOWN = "?";

  /** The setting that names the file a transform reads its SQL from. */
  private static final String SQL_FROM_FILE = "sql_from_file";

  /** The settings of an action: whether it reads its SQL from a file, and which file. */
  private static final String ACTION_SQL_FROM_FILE = "sqlfromfile";

  private static final String ACTION_SQL_FILENAME = "sqlfilename";

  /** The setting of an action that says whether it uses its own SQL or the table it names. */
  private static final String IS_CUSTOM_SQL = "is_custom_sql";

  /** The setting of an action that says whether its tables are in the rows it gets. */
  private static final String TABLES_IN_ROWS = "arg_from_previous";

  /** The plugins that have a connection for something else: to check it, or for a sequence. */
  private static final Set<String> WITHOUT_TABLES =
      Set.of("CHECK_DB_CONNECTIONS", "Sequence", "SnowflakeWarehouseManager");

  private static final List<HopMetadataPropertyType> SQL_TYPES =
      List.of(
          HopMetadataPropertyType.RDBMS_SQL,
          HopMetadataPropertyType.RDBMS_SQL_SELECT,
          HopMetadataPropertyType.RDBMS_SQL_INSERT,
          HopMetadataPropertyType.RDBMS_SQL_UPDATE,
          HopMetadataPropertyType.RDBMS_SQL_DELETE,
          HopMetadataPropertyType.RDBMS_SQL_BULK);

  /** What stands for a variable in SQL while it is parsed: a name in any dialect. */
  private static final String STAND_IN = "hop_variable_%d_";

  private static final Pattern STAND_IN_PATTERN =
      Pattern.compile("hop_variable_(\\d+)_", Pattern.CASE_INSENSITIVE);

  /**
   * How a transform or action uses a table.
   *
   * @param type the type of the edge to the table, such as {@link McpIds#EDGE_READS}
   * @param connection the connection it is reached with
   * @param table the table, with its schema when it has one, or {@link #UNKNOWN}. Named as the
   *     project names it: a variable in it stays an expression
   */
  record Use(String type, String connection, String table) {}

  private final IHopMetadataProvider metadataProvider;
  private final IVariables variables;
  private final UnaryOperator<String> sqlFiles;

  /** The namespace of each connection, which tells the parser its dialect; "" when unknown. */
  private final Map<String, String> namespaces = new HashMap<>();

  /**
   * @param metadataProvider the metadata of the project, with its connections
   * @param variables the variables of the project
   * @param sqlFiles gives the SQL in a file of the project, or null when that can't be read
   */
  TableFinder(
      IHopMetadataProvider metadataProvider, IVariables variables, UnaryOperator<String> sqlFiles) {
    this.metadataProvider = metadataProvider;
    this.variables = variables;
    this.sqlFiles = sqlFiles;
  }

  /**
   * The tables a transform or action uses. With a relational connection there is always one: {@link
   * #UNKNOWN} when its settings don't tell them all. Only a few plugins never use one.
   */
  Set<Use> find(String pluginId, Object metadata) {
    Set<Use> uses = new LinkedHashSet<>();
    if (pluginId != null && WITHOUT_TABLES.contains(pluginId)) {
      return uses;
    }
    List<String> connections = values(metadata, HopMetadataPropertyType.RDBMS_CONNECTION);
    if (connections.isEmpty()) {
      return uses;
    }
    String connection = connections.get(0);
    LineageMetadataWalker.Declaration declared = LineageMetadataWalker.read(metadata);
    if (declared != null) {
      String type =
          declared.operation() == RelationalIoOperation.READ
              ? McpIds.EDGE_READS
              : McpIds.EDGE_WRITES;
      uses.add(
          new Use(
              type,
              connection,
              declared.isUsable() ? name(declared.schemaName(), declared.tableName()) : UNKNOWN));
      return uses;
    }
    boolean allKnown = !takesTableFromField(metadata) && !isOn(metadata, TABLES_IN_ROWS);
    Boolean customSql = yesOrNo(metadata, IS_CUSTOM_SQL);
    if (!Boolean.FALSE.equals(customSql)) {
      for (String sql : sql(metadata)) {
        allKnown &= addTables(uses, connection, sql);
      }
    }
    if (!Boolean.TRUE.equals(customSql) && !isOn(metadata, TABLES_IN_ROWS)) {
      for (String table : tables(metadata)) {
        uses.add(new Use(McpIds.EDGE_USES_TABLE, connection, table));
      }
    }
    if (!allKnown || uses.isEmpty()) {
      connections.forEach(c -> uses.add(new Use(McpIds.EDGE_USES_TABLE, c, UNKNOWN)));
    }
    return uses;
  }

  /** The tables that settings name: one, or one for each item of a list, as in Truncate tables. */
  private static List<String> tables(Object metadata) {
    List<String> tables = new ArrayList<>();
    for (HopMetadataProperties.Property property : HopMetadataProperties.of(metadata.getClass())) {
      if (property.itemClass() != null && settingOf(metadata, property) instanceof List<?> items) {
        items.forEach(item -> addTable(tables, item));
      }
    }
    if (tables.isEmpty()) {
      addTable(tables, metadata);
    }
    return tables;
  }

  /** Add the table that a transform, an action or an item of a list names, with its schema. */
  private static void addTable(List<String> tables, Object owner) {
    String table = value(owner, HopMetadataPropertyType.RDBMS_TABLE);
    if (table != null) {
      tables.add(name(value(owner, HopMetadataPropertyType.RDBMS_SCHEMA), table));
    }
  }

  /** The SQL of a transform or action, as it is in the project. Null for SQL that can't be read. */
  private List<String> sql(Object metadata) {
    String file = text(metadata, SQL_FROM_FILE);
    if (isOn(metadata, ACTION_SQL_FROM_FILE)) {
      file = StringUtils.defaultString(text(metadata, ACTION_SQL_FILENAME));
    }
    List<String> statements = new ArrayList<>();
    if (file != null) {
      statements.add(sqlFiles.apply(file));
    } else if (metadata instanceof IDeclaresLineage declaring) {
      statements.addAll(declaredSql(declaring));
    } else {
      SQL_TYPES.forEach(type -> statements.addAll(values(metadata, type)));
    }
    return statements;
  }

  /** The text of a setting, or null when there is none. */
  private static String text(Object metadata, String key) {
    return HopMetadataPropertyWalker.collectStrings(metadata, HopMetadataPropertyType.NONE).stream()
        .filter(property -> key.equals(property.key()) && StringUtils.isNotBlank(property.value()))
        .map(StringProperty::value)
        .findFirst()
        .orElse(null);
  }

  private static boolean isOn(Object metadata, String key) {
    return Boolean.TRUE.equals(yesOrNo(metadata, key));
  }

  /** What a setting says that is yes or no, or null when there is no such setting. */
  private static Boolean yesOrNo(Object metadata, String key) {
    for (HopMetadataProperties.Property property : HopMetadataProperties.of(metadata.getClass())) {
      if (key.equals(property.key()) && boolean.class.equals(property.type())) {
        return (Boolean) settingOf(metadata, property);
      }
    }
    return null;
  }

  /** What a setting holds, or null when it can't be read. */
  private static Object settingOf(Object metadata, HopMetadataProperties.Property property) {
    try {
      return ReflectionUtil.getFieldValue(
          metadata, property.field().getName(), boolean.class.equals(property.type()));
    } catch (HopException e) {
      return null;
    }
  }

  /** Asked without the variables of the project: their values aren't harvested. */
  private static List<String> declaredSql(IDeclaresLineage declaring) {
    try {
      return declaring.declaredLineage(new Variables(), new RowMeta()).stream()
          .filter(IDeclaresLineage.DeclaredSql.class::isInstance)
          .map(declaration -> ((IDeclaresLineage.DeclaredSql) declaration).sql())
          .toList();
    } catch (Exception e) {
      return List.of();
    }
  }

  /**
   * Add the tables of SQL.
   *
   * @return whether every statement told its tables
   */
  private boolean addTables(Set<Use> uses, String connection, String sql) {
    if (sql == null) {
      return false;
    }
    List<String> expressions = new ArrayList<>();
    String parsable =
        ProjectHarvester.VARIABLE_REFERENCE
            .matcher(sql)
            .replaceAll(
                match -> {
                  expressions.add(match.group());
                  return STAND_IN.formatted(expressions.size() - 1);
                });
    String namespace = namespaces.computeIfAbsent(connection, this::namespace);
    boolean mysql = namespace.startsWith("mysql:");
    boolean allKnown = true;
    for (String statement : new SqlScriptParser(mysql).split(parsable)) {
      if (StringUtils.isBlank(statement)) {
        continue;
      }
      SqlTableScanner.Tables tables = tables(statement, namespace, mysql);
      allKnown &= tables.complete();
      for (String table : tables.inputs()) {
        uses.add(new Use(McpIds.EDGE_READS, connection, withVariables(table, expressions)));
      }
      for (String table : tables.outputs()) {
        uses.add(new Use(McpIds.EDGE_WRITES, connection, withVariables(table, expressions)));
      }
    }
    return allKnown;
  }

  private String namespace(String connection) {
    try {
      DatabaseMeta database =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
      return StringUtils.defaultString(LineageRelationalIdentity.namespace(database, variables));
    } catch (Exception e) {
      return "";
    }
  }

  private static SqlTableScanner.Tables tables(String statement, String namespace, boolean mysql) {
    LineageSqlTables.Tables parsed = LineageSqlTables.parse(statement, namespace);
    SqlTableScanner.Tables tables =
        new SqlTableScanner.Tables(names(parsed.inputs()), names(parsed.outputs()), true);
    return tables.isEmpty() ? SqlTableScanner.scan(statement, mysql) : tables;
  }

  private static Set<String> names(List<RelationalTable> tables) {
    return tables.stream()
        .map(table -> name(table.getDatabase(), table.getSchema(), table.getTable()))
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  /** A name with the variables that were taken out of the SQL. */
  private static String withVariables(String name, List<String> expressions) {
    return STAND_IN_PATTERN
        .matcher(name)
        .replaceAll(
            match -> {
              int index = Integer.parseInt(match.group(1));
              return Matcher.quoteReplacement(
                  index < expressions.size() ? expressions.get(index) : match.group());
            });
  }

  private static String name(String... parts) {
    return Stream.of(parts)
        .filter(StringUtils::isNotBlank)
        .map(String::trim)
        .collect(Collectors.joining("."));
  }

  /** Whether a field names the table: that is only known when it runs. */
  private static boolean takesTableFromField(Object metadata) {
    return HopMetadataPropertyWalker.collectStrings(metadata, HopMetadataPropertyType.RDBMS_TABLE)
        .stream()
        .anyMatch(property -> isFieldName(property) && StringUtils.isNotBlank(property.value()));
  }

  /** Some settings that are marked as a table or schema hold the name of a field with it. */
  private static boolean isFieldName(StringProperty property) {
    return Strings.CI.endsWith(property.key(), "field");
  }

  private static String value(Object metadata, HopMetadataPropertyType type) {
    List<String> values = values(metadata, type);
    return values.isEmpty() ? null : values.get(0);
  }

  private static List<String> values(Object metadata, HopMetadataPropertyType type) {
    return HopMetadataPropertyWalker.collectStrings(metadata, type).stream()
        .filter(property -> StringUtils.isNotBlank(property.value()) && !isFieldName(property))
        .map(StringProperty::value)
        .toList();
  }
}
