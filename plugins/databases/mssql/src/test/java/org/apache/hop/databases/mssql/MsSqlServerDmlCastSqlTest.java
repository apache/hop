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

package org.apache.hop.databases.mssql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.DatabaseMetaData;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlColumns;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatementBuilder;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.junit.dml.ColumnMetaDataStub;
import org.apache.hop.junit.dml.ColumnMetaDataStub.Column;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The casts the MsSqlServer dialect writes into its MERGE, read from the column types a driver
 * reports.
 */
class MsSqlServerDmlCastSqlTest {

  private static final MsSqlServerDatabaseMeta DIALECT = new MsSqlServerDatabaseMeta();

  private static final DatabaseMetaData METADATA =
      ColumnMetaDataStub.of(
          "Microsoft SQL Server",
          "target",
          List.of(
              new Column("id", "int identity", Types.INTEGER, 10, 0),
              new Column("name", "varchar", Types.VARCHAR, 5, null),
              new Column("uname", "nvarchar", Types.NVARCHAR, 5, null),
              new Column("code", "char", Types.CHAR, 3, null),
              new Column("ucode", "nchar", Types.NCHAR, 3, null),
              new Column("bytes", "varbinary", Types.VARBINARY, 4, null),
              new Column("fixed", "binary", Types.BINARY, 4, null),
              new Column("amount", "decimal", Types.DECIMAL, 10, 2),
              new Column("label", "sysname", Types.NVARCHAR, 128, null),
              new Column("text", "varchar", Types.VARCHAR, Integer.MAX_VALUE, null),
              new Column("ts", "datetime2", Types.TIMESTAMP, 27, 7),
              new Column("price", "money", Types.DECIMAL, 19, 4)));

  @BeforeAll
  static void initHop() throws Exception {
    HopClientEnvironment.init();
  }

  private static DatabaseMeta databaseMeta() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(DIALECT);
    return databaseMeta;
  }

  private static List<DmlColumn> columns(String... names) throws Exception {
    return DmlColumns.fromTable(METADATA, DIALECT, null, "target", List.of(names));
  }

  /** The cast types of a statement's parameters, in order. */
  private static List<String> casts(String sql) {
    List<String> casts = new ArrayList<>();
    Matcher matcher =
        Pattern.compile("CAST\\(\\? AS ([^()]+(?:\\([^()]*\\))?[^()]*)\\)").matcher(sql);
    while (matcher.find()) {
      casts.add(matcher.group(1));
    }
    return casts;
  }

  private static String sql(DmlSpec spec, DmlSyntax.Upsert upsert) throws Exception {
    return DmlStatementBuilder.upsert(databaseMeta(), DIALECT.getDmlSyntax(), upsert, spec)
        .getSql();
  }

  /**
   * The casts change no value: character and binary types are cast to their {@code (max)} type,
   * since SQL Server would cut a longer value cast to {@code varchar(5)}, and a decimal to the
   * widest scale for its integer digits, since a cast to {@code decimal(10,2)} would round a key.
   */
  @Test
  void castTypesAreWideEnough() throws Exception {
    List<String> types =
        List.of(
            "int",
            "varchar(max)",
            "nvarchar(max)",
            "varchar(max)",
            "nvarchar(max)",
            "varbinary(max)",
            "varbinary(max)",
            "decimal(38,30)",
            "nvarchar(max)",
            "varchar(max)",
            "datetime2",
            "money");
    List<DmlColumn> all =
        columns(
            "id", "name", "uname", "code", "ucode", "bytes", "fixed", "amount", "label", "text",
            "ts", "price");
    DmlSyntax.Upsert merge = DIALECT.getDmlSyntax().upsert(UpsertForm.MERGE);
    assertEquals(
        types,
        casts(
            sql(
                DmlSpec.upsert(
                    "target", all.subList(0, 1), all.subList(1, 12), all.subList(1, 12), false),
                merge)));
  }

  /** SQL Server has no {@code <>} on text, ntext, image, xml and the spatial types. */
  @Test
  void typesWithoutComparison() {
    for (String type : new String[] {"text", "ntext", "image", "xml", "geometry", "geography"}) {
      assertFalse(DIALECT.isDmlComparable(type, Types.LONGVARCHAR), type);
    }
    for (String type : new String[] {"varchar", "nvarchar", "varbinary", "int", "datetime2"}) {
      assertTrue(DIALECT.isDmlComparable(type, Types.VARCHAR), type);
    }
    // A dialect that extends it, as the native one does, inherits it.
    assertFalse(new MsSqlServerDatabaseMeta() {}.isDmlComparable("xml", Types.LONGNVARCHAR));
  }

  /**
   * Statements of several rows are cast as the MERGE is, with the same wide types, also the VALUES
   * list of an INSERT (castValuesLists), except that character types in that list become {@code
   * nvarchar(max)}: a cast to {@code varchar} would convert the value to the database's default
   * code page rather than the column's. One row is not cast.
   */
  @Test
  void statementsOfSeveralRowsAreCastWideEnough() throws Exception {
    List<DmlColumn> all =
        columns(
            "id", "name", "uname", "code", "ucode", "bytes", "fixed", "amount", "label", "text",
            "ts", "price");
    List<String> types =
        List.of(
            "int",
            "nvarchar(max)",
            "nvarchar(max)",
            "nvarchar(max)",
            "nvarchar(max)",
            "varbinary(max)",
            "varbinary(max)",
            "decimal(38,30)",
            "nvarchar(max)",
            "nvarchar(max)",
            "datetime2",
            "money");
    List<String> twice = new ArrayList<>(types);
    twice.addAll(types);
    assertEquals(twice, casts(rowsSql(DmlSpec.insert("target", all), 2)));
    // The source of a multi-row UPDATE is cast as the MERGE source is: character types stay
    // varchar(max). Known: that converts a value to the database's default code page, as for the
    // MERGE source; INSERT lists are nvarchar(max) for that reason.
    List<String> sourceTypes =
        List.of(
            "int",
            "varchar(max)",
            "nvarchar(max)",
            "varchar(max)",
            "nvarchar(max)",
            "varbinary(max)",
            "varbinary(max)",
            "decimal(38,30)",
            "nvarchar(max)",
            "varchar(max)",
            "datetime2",
            "money");
    List<String> sourceTwice = new ArrayList<>(sourceTypes);
    sourceTwice.addAll(sourceTypes);
    assertEquals(
        sourceTwice,
        casts(rowsSql(DmlSpec.update("target", all.subList(0, 1), all.subList(1, 12)), 2)));
    assertEquals(
        List.of("int", "varchar(max)", "decimal(38,30)", "int", "varchar(max)", "decimal(38,30)"),
        casts(rowsSql(DmlSpec.delete("target", columns("id", "name", "amount")), 2)));
  }

  /**
   * A key parameter is cast to the type the driver sends its value with, which is what the one-row
   * {@code key = ?} compares: a cast to the column type would cut the time of a Date key on a
   * {@code date} column, or truncate 1.5 on an {@code int} column, and match another row.
   */
  @Test
  void keysAreCastAsTheyAreBound() {
    assertEquals("bigint", DIALECT.getDmlKeyCastType("int", new ValueMetaInteger("k")));
    assertEquals("float", DIALECT.getDmlKeyCastType("int", new ValueMetaNumber("k")));
    assertEquals("float", DIALECT.getDmlKeyCastType("decimal(38,30)", new ValueMetaNumber("k")));
    assertEquals("datetime2(7)", DIALECT.getDmlKeyCastType("date", new ValueMetaDate("k")));
    assertEquals(
        "datetime2(7)", DIALECT.getDmlKeyCastType("datetime", new ValueMetaTimestamp("k")));
    IValueMeta dateOnly = new ValueMetaDate("k");
    dateOnly.setPrecision(1);
    assertEquals("date", DIALECT.getDmlKeyCastType("datetime2", dateOnly), "bound with setDate");
    // A BigNumber is sent as a decimal of its own scale: integer and money columns are widened.
    assertEquals("decimal(38,28)", DIALECT.getDmlKeyCastType("int", new ValueMetaBigNumber("k")));
    assertEquals(
        "decimal(38,19)", DIALECT.getDmlKeyCastType("bigint", new ValueMetaBigNumber("k")));
    assertEquals(
        "decimal(38,28)", DIALECT.getDmlKeyCastType("int identity", new ValueMetaBigNumber("k")));
    assertEquals("decimal(38,23)", DIALECT.getDmlKeyCastType("money", new ValueMetaBigNumber("k")));
    assertEquals(
        "decimal(38,30)", DIALECT.getDmlKeyCastType("decimal(38,30)", new ValueMetaBigNumber("k")));
    // Text keeps the column's cast type, with its collation.
    assertEquals(
        "varchar(max)", DIALECT.getDmlKeyCastType("varchar(max)", new ValueMetaString("k")));
  }

  @Test
  void keysOfAStatementOfSeveralRowsAreCastAsBoundAndTheOtherColumnsAsTheirColumn()
      throws Exception {
    List<DmlColumn> columns = columns("id", "ts", "amount", "name");
    IRowMeta bindRowMeta = new RowMeta();
    bindRowMeta.addValueMeta(new ValueMetaInteger("id"));
    bindRowMeta.addValueMeta(new ValueMetaDate("ts"));
    bindRowMeta.addValueMeta(new ValueMetaNumber("amount"));
    bindRowMeta.addValueMeta(new ValueMetaString("name"));

    DmlSpec delete =
        DmlSpec.delete("target", columns.subList(0, 2)).withKeysCastAsBound(DIALECT, bindRowMeta);
    assertEquals(
        List.of("bigint", "datetime2(7)", "bigint", "datetime2(7)"), casts(rowsSql(delete, 2)));

    // The keys in the source of an UPDATE; the SET column keeps its column type.
    DmlSpec update =
        DmlSpec.update("target", columns.subList(0, 3), columns.subList(3, 4))
            .withKeysCastAsBound(DIALECT, bindRowMeta);
    assertEquals(
        List.of("bigint", "datetime2(7)", "float", "varchar(max)"),
        casts(rowsSql(update, 2)).subList(0, 4));

    // The keys of a MERGE source too.
    DmlSpec merge =
        DmlSpec.upsert("target", columns.subList(0, 2), columns.subList(2, 4), List.of(), false)
            .withKeysCastAsBound(DIALECT, bindRowMeta);
    String mergeSql = sql(merge, DIALECT.getDmlSyntax().upsert(UpsertForm.MERGE));
    assertEquals(
        List.of("bigint", "datetime2(7)", "decimal(38,30)"), casts(mergeSql).subList(0, 3));

    DmlSpec insert = DmlSpec.insert("target", columns);
    assertSame(insert, insert.withKeysCastAsBound(DIALECT, bindRowMeta), "an INSERT has no keys");
  }

  /**
   * A character parameter of a derived table is converted with its column's collation when the
   * table gave one, in the MERGE source and in the rows of an UPDATE or DELETE; the VALUES list of
   * an INSERT stays nvarchar(max).
   */
  @Test
  void aParameterOfADerivedTableIsConvertedWithItsColumnsCollation() throws Exception {
    DmlColumn key = new DmlColumn("k", "varchar(max)", true, "Latin1_General_100_CI_AS_SC_UTF8");
    DmlColumn greek = new DmlColumn("g", "varchar(max)", true, "Greek_CI_AS");
    DmlColumn number = new DmlColumn("n", "int", true, null);
    String keyCast = "CAST(? COLLATE Latin1_General_100_CI_AS_SC_UTF8 AS varchar(max))";
    String greekCast = "CAST(? COLLATE Greek_CI_AS AS varchar(max))";

    String update = rowsSql(DmlSpec.update("target", List.of(key), List.of(greek, number)), 2);
    assertTrue(update.contains(keyCast) && update.contains(greekCast), update);
    // A composite key joins a derived table; a single key column is an uncast IN list, compared
    // as the parameter of a one-row DELETE is.
    String delete = rowsSql(DmlSpec.delete("target", List.of(key, number)), 2);
    assertTrue(delete.contains(keyCast), delete);
    String merge =
        sql(
            DmlSpec.upsert("target", List.of(key), List.of(greek), List.of(greek), false),
            DIALECT.getDmlSyntax().upsert(UpsertForm.MERGE));
    assertTrue(merge.contains(keyCast) && merge.contains(greekCast), merge);
    String insert = rowsSql(DmlSpec.insert("target", List.of(key, greek, number)), 2);
    assertFalse(insert.contains("COLLATE"), insert);
    assertTrue(insert.contains("CAST(? AS nvarchar(max))"), insert);
  }

  @Test
  void characterTypesOfAValuesListAreUnicode() {
    for (String type : new String[] {"varchar(max)", "VARCHAR(MAX)", "char(10)", "text"}) {
      assertEquals("nvarchar(max)", DIALECT.getDmlValuesListCastType(type), type);
    }
    for (String type :
        new String[] {"nvarchar(max)", "ntext", "varbinary(max)", "decimal(38,30)", "int"}) {
      assertEquals(type, DIALECT.getDmlValuesListCastType(type), type);
    }
    // The MERGE source keeps varchar(max): an nvarchar key would cost the index seek.
    assertEquals("varchar(max)", DIALECT.getDmlCastType("varchar", Types.VARCHAR, 5, 0));
  }

  private static String rowsSql(DmlSpec spec, int rows) throws Exception {
    return DmlStatementBuilder.build(databaseMeta(), DIALECT.getDmlSyntax(), null, spec, rows)
        .getSql();
  }
}
