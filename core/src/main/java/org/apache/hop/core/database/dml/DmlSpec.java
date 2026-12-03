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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;

/**
 * What a DML statement does, independent of how a database writes it: the operation (an upsert, or
 * a plain INSERT, UPDATE or DELETE), the target table, the key columns that identify a row (always
 * matched with "="), the columns written on insert and those written on update.
 *
 * <p>The values of one row are passed as a bind row that holds one value per source column: the key
 * columns first, then the other columns, each column once whatever the number of lists it is in.
 * Every statement built for this spec says where each of its parameters comes from in that row, see
 * {@link DmlStatement#getLayout()}.
 */
@Getter
public final class DmlSpec {

  /** What the statement does. */
  private final DmlOperation operation;

  /** The target table, already quoted and schema-qualified. */
  private final String quotedTable;

  /** The columns that identify a row; empty for INSERT. */
  private final List<DmlColumn> keys;

  /** The columns written by the insert, keys excluded. */
  private final List<DmlColumn> inserted;

  /**
   * The columns written by the update; empty for an insert-only upsert. Key columns in this list
   * are never updated.
   */
  private final List<DmlColumn> updated;

  /**
   * Update a matched row only when one of the updated columns differs, comparing NULLs as equal: an
   * upsert, or an UPDATE of several rows. When a column of the SET list can't be compared, every
   * matched row is updated, see {@link #getUncomparableSetColumns()}.
   */
  private final boolean updateOnlyChanged;

  /**
   * An UPDATE of several rows numbers its rows 1, 2, ... in its source and returns the number of
   * every row that changed a record, see {@link #withRowNumbersReturned()}.
   */
  private final boolean returningRowNumbers;

  /** Every column a bind row holds, keys first, each once. */
  private final List<DmlColumn> sourceColumns;

  /** The updated columns that are not key columns: the SET list. */
  private final List<DmlColumn> setColumns;

  private DmlSpec(
      DmlOperation operation,
      String quotedTable,
      List<DmlColumn> keys,
      List<DmlColumn> inserted,
      List<DmlColumn> updated,
      boolean updateOnlyChanged)
      throws HopDatabaseException {
    this(operation, quotedTable, keys, inserted, updated, updateOnlyChanged, false);
  }

  private DmlSpec(
      DmlOperation operation,
      String quotedTable,
      List<DmlColumn> keys,
      List<DmlColumn> inserted,
      List<DmlColumn> updated,
      boolean updateOnlyChanged,
      boolean returningRowNumbers)
      throws HopDatabaseException {
    this.operation = operation;
    this.returningRowNumbers = returningRowNumbers;
    this.quotedTable = quotedTable;
    this.keys = keys == null ? List.of() : List.copyOf(keys);
    this.inserted = inserted == null ? List.of() : List.copyOf(inserted);
    this.updated = updated == null ? List.of() : List.copyOf(updated);
    this.updateOnlyChanged = updateOnlyChanged;

    if (operation == DmlOperation.UPSERT && this.keys.isEmpty()) {
      throw new HopDatabaseException("An upsert needs at least one key column");
    }
    if (operation != DmlOperation.INSERT && this.keys.isEmpty()) {
      throw new HopDatabaseException("A " + operation + " needs at least one key column");
    }

    Set<String> names = new HashSet<>();
    List<DmlColumn> source = new ArrayList<>();
    for (List<DmlColumn> columns : List.of(this.keys, this.inserted, this.updated)) {
      for (DmlColumn column : columns) {
        if (names.add(upper(column))) {
          source.add(column);
        }
      }
    }
    this.sourceColumns = List.copyOf(source);

    Set<String> keyNames = new HashSet<>();
    for (DmlColumn key : this.keys) {
      keyNames.add(upper(key));
    }
    List<DmlColumn> set = new ArrayList<>();
    Set<String> setNames = new HashSet<>();
    for (DmlColumn column : this.updated) {
      if (!keyNames.contains(upper(column)) && setNames.add(upper(column))) {
        set.add(column);
      }
    }
    this.setColumns = List.copyOf(set);

    if (operation == DmlOperation.INSERT && this.sourceColumns.isEmpty()) {
      throw new HopDatabaseException("An INSERT needs at least one column");
    }
    if (operation == DmlOperation.UPDATE && this.setColumns.isEmpty()) {
      throw new HopDatabaseException("An UPDATE needs at least one column that is not a key");
    }
  }

  /**
   * @param quotedTable the target table, quoted and schema-qualified
   * @param columns the columns to insert
   */
  public static DmlSpec insert(String quotedTable, List<DmlColumn> columns)
      throws HopDatabaseException {
    return new DmlSpec(DmlOperation.INSERT, quotedTable, List.of(), columns, List.of(), false);
  }

  /**
   * @param quotedTable the target table, quoted and schema-qualified
   * @param keys the columns that identify a row
   * @param set the columns to update; key columns among them are left alone
   */
  public static DmlSpec update(String quotedTable, List<DmlColumn> keys, List<DmlColumn> set)
      throws HopDatabaseException {
    return update(quotedTable, keys, set, false);
  }

  /**
   * An UPDATE that, with {@code updateOnlyChanged}, leaves a matched row alone when none of the set
   * columns differs, comparing NULLs as equal. Its update count then counts the rows that changed.
   * The statements of such a spec are written in the dialect's {@link DmlSyntax.UpdateForm}, also
   * for one row, see {@link DmlStatementBuilder}.
   *
   * @param quotedTable the target table, quoted and schema-qualified
   * @param keys the columns that identify a row
   * @param set the columns to update; key columns among them are left alone
   * @param updateOnlyChanged true to update a matched row only when one of the set columns differs
   */
  public static DmlSpec update(
      String quotedTable, List<DmlColumn> keys, List<DmlColumn> set, boolean updateOnlyChanged)
      throws HopDatabaseException {
    return new DmlSpec(DmlOperation.UPDATE, quotedTable, keys, List.of(), set, updateOnlyChanged);
  }

  /**
   * @param quotedTable the target table, quoted and schema-qualified
   * @param keys the columns that identify a row
   */
  public static DmlSpec delete(String quotedTable, List<DmlColumn> keys)
      throws HopDatabaseException {
    return new DmlSpec(DmlOperation.DELETE, quotedTable, keys, List.of(), List.of(), false);
  }

  /**
   * @param quotedTable the target table, quoted and schema-qualified
   * @param keys the columns that identify a row, always inserted
   * @param inserted the other columns written on insert
   * @param updated the columns written on update; empty for insert-only
   * @param updateOnlyChanged true to update a matched row only when one of the updated columns
   *     differs, comparing NULLs as equal
   * @throws HopDatabaseException without a key column
   */
  public static DmlSpec upsert(
      String quotedTable,
      List<DmlColumn> keys,
      List<DmlColumn> inserted,
      List<DmlColumn> updated,
      boolean updateOnlyChanged)
      throws HopDatabaseException {
    return new DmlSpec(
        DmlOperation.UPSERT, quotedTable, keys, inserted, updated, updateOnlyChanged);
  }

  /**
   * This spec with its key parameters cast as the one-row statement types them, see {@link
   * org.apache.hop.core.database.IDatabase#getDmlKeyCastType}. A key column without a cast type, or
   * whose type the dialect keeps, stays as it is; a key that gets another type loses its cast
   * collation, which belongs to the column's own type.
   *
   * <p>An INSERT has no keys, and an UPSERT keeps them as they are: the one-row upsert ({@link
   * DmlStatementBuilder#upsert}) already casts its key parameters to the column type, so the
   * statement of several rows has to cast them the same way to match the same rows.
   *
   * @param dialect the database the statements run on
   * @param bindRowMeta how each source column is bound, in the order of {@code getSourceColumns()}
   * @return this spec, or a copy with other key types
   */
  public DmlSpec withKeysCastAsBound(IDatabase dialect, IRowMeta bindRowMeta) {
    if (operation == DmlOperation.INSERT
        || operation == DmlOperation.UPSERT
        || dialect == null
        || bindRowMeta == null) {
      return this;
    }
    int[] indexes = getKeyIndexes();
    List<DmlColumn> typed = new ArrayList<>(keys.size());
    boolean changed = false;
    for (int i = 0; i < keys.size(); i++) {
      DmlColumn key = keys.get(i);
      IValueMeta bindType =
          indexes[i] < bindRowMeta.size() ? bindRowMeta.getValueMeta(indexes[i]) : null;
      String type =
          key.nativeType() == null || bindType == null
              ? null
              : dialect.getDmlKeyCastType(key.nativeType(), bindType);
      if (type == null || type.equals(key.nativeType())) {
        typed.add(key);
      } else {
        typed.add(new DmlColumn(key.column(), type, key.comparable(), null, key.boundCastType()));
        changed = true;
      }
    }
    if (!changed) {
      return this;
    }
    try {
      return new DmlSpec(
          operation, quotedTable, typed, inserted, updated, updateOnlyChanged, returningRowNumbers);
    } catch (HopDatabaseException e) {
      // The same columns as this spec, which was valid.
      throw new IllegalStateException(e);
    }
  }

  /**
   * An UPDATE of changed rows only, whose statements of several rows say which of their rows
   * changed a record: the source numbers its rows 1, 2, ... and the statement returns the number of
   * every row it matched, {@code RETURNING s.row}. An update count can't say that when a row
   * matches several records, on a key that is not unique. Only for a database whose syntax declares
   * {@link DmlSyntax#updateReturnsSource()}; a statement of one row is written without it and its
   * update count says what it did. Run such a statement with {@code executeQuery}.
   *
   * @return a copy that returns the row numbers
   * @throws HopDatabaseException when this is not an UPDATE of changed rows only
   */
  public DmlSpec withRowNumbersReturned() throws HopDatabaseException {
    if (operation != DmlOperation.UPDATE || !updateOnlyChanged) {
      throw new HopDatabaseException(
          "Only an UPDATE of changed rows only returns the numbers of its rows");
    }
    return new DmlSpec(operation, quotedTable, keys, inserted, updated, true, true);
  }

  /**
   * Casts the parameters of a derived table that a dialect without parameter casts can't type from
   * the value alone, from the type Hop binds each source column with ({@link
   * IDatabase#getDmlBoundParameterCastType}). On MySQL a server-prepared {@code ?} of a derived
   * table is text in the connection's character set, so bytes that aren't valid in it fail to
   * convert; {@code CAST(? AS BINARY)} keeps them bytes. A dialect that casts its parameters
   * ({@link DmlSyntax#castParameters()}) ignores this.
   *
   * @param dialect the database the statements run on
   * @param bindRowMeta how each source column is bound, in the order of {@code getSourceColumns()}
   * @return this spec, or a copy whose columns carry the casts
   */
  public DmlSpec withParametersCastAsBound(IDatabase dialect, IRowMeta bindRowMeta) {
    if (dialect == null || bindRowMeta == null) {
      return this;
    }
    Map<String, String> casts = new HashMap<>();
    for (int i = 0; i < sourceColumns.size() && i < bindRowMeta.size(); i++) {
      String type = dialect.getDmlBoundParameterCastType(bindRowMeta.getValueMeta(i));
      if (type != null) {
        casts.put(upper(sourceColumns.get(i)), type);
      }
    }
    if (casts.isEmpty()) {
      return this;
    }
    try {
      return new DmlSpec(
          operation,
          quotedTable,
          castAsBound(keys, casts),
          castAsBound(inserted, casts),
          castAsBound(updated, casts),
          updateOnlyChanged,
          returningRowNumbers);
    } catch (HopDatabaseException e) {
      // The same columns as this spec, which was valid.
      throw new IllegalStateException(e);
    }
  }

  private static List<DmlColumn> castAsBound(List<DmlColumn> columns, Map<String, String> casts) {
    List<DmlColumn> cast = new ArrayList<>(columns.size());
    for (DmlColumn column : columns) {
      String type = casts.get(upper(column));
      cast.add(type == null ? column : column.withBoundCastType(type));
    }
    return cast;
  }

  /**
   * @return the columns an upsert inserts: the keys, then the inserted columns, each once
   */
  public List<DmlColumn> getInsertColumns() {
    List<DmlColumn> columns = new ArrayList<>();
    Set<String> names = new HashSet<>();
    for (List<DmlColumn> list : List.of(keys, inserted)) {
      for (DmlColumn column : list) {
        if (names.add(upper(column))) {
          columns.add(column);
        }
      }
    }
    return columns;
  }

  /**
   * @return the updated columns that an upsert does not insert. {@code ON CONFLICT} and {@code ON
   *     DUPLICATE KEY} can only update a column from the row they tried to insert, so they can't
   *     write these.
   */
  public List<DmlColumn> getUpdateOnlyColumns() {
    Set<String> insertNames = new HashSet<>();
    for (DmlColumn column : getInsertColumns()) {
      insertNames.add(upper(column));
    }
    List<DmlColumn> columns = new ArrayList<>();
    for (DmlColumn column : setColumns) {
      if (!insertNames.contains(upper(column))) {
        columns.add(column);
      }
    }
    return columns;
  }

  /**
   * @return the columns of the SET list that the database can't compare with {@code <>}. With one
   *     of them, an update of changed rows only can't tell whether a row changed, and updates every
   *     matched row.
   */
  public List<DmlColumn> getUncomparableSetColumns() {
    return setColumns.stream().filter(column -> !column.comparable()).toList();
  }

  /**
   * @return the position of every key column in {@code getSourceColumns()}, in key order
   */
  public int[] getKeyIndexes() {
    int[] indexes = new int[keys.size()];
    for (int i = 0; i < indexes.length; i++) {
      indexes[i] = sourceIndex(keys.get(i));
    }
    return indexes;
  }

  /**
   * @return the position of the column in {@code getSourceColumns()}, matched ignoring case
   */
  int sourceIndex(DmlColumn column) {
    String name = upper(column);
    for (int i = 0; i < sourceColumns.size(); i++) {
      if (upper(sourceColumns.get(i)).equals(name)) {
        return i;
      }
    }
    throw new IllegalArgumentException("Column " + column.column() + " is not in the spec");
  }

  static String upper(DmlColumn column) {
    return column.column() == null ? "" : column.column().toUpperCase(Locale.ROOT);
  }

  @Override
  public String toString() {
    return operation + " " + quotedTable + " keys=" + keys + " source=" + sourceColumns;
  }
}
