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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.i18n.BaseMessages;

/**
 * Puts the columns of a query result in the order and types of a schema definition. Columns are
 * found by name, without regard to case; columns the definition doesn't declare are left out, and a
 * value of another type is converted to the declared type.
 */
public final class SchemaDefinitionMapping {

  private static final Class<?> PKG = SchemaDefinitionMapping.class;

  private final String definitionName;
  private final IRowMeta declared;
  private final IRowMeta actual;
  private final int[] indexes;

  private SchemaDefinitionMapping(
      String definitionName, IRowMeta declared, IRowMeta actual, int[] indexes) {
    this.definitionName = definitionName;
    this.declared = declared;
    this.actual = actual;
    this.indexes = indexes;
  }

  /**
   * Maps the declared fields onto the columns of a query result.
   *
   * @param definitionName the name of the schema definition, for the errors
   * @param declared the fields of the schema definition
   * @param actual the columns the query returns
   * @throws HopException when a declared field is not in the query result
   */
  public static SchemaDefinitionMapping of(
      String definitionName, IRowMeta declared, IRowMeta actual) throws HopException {
    int[] indexes = new int[declared.size()];
    for (int i = 0; i < declared.size(); i++) {
      String name = declared.getValueMeta(i).getName();
      indexes[i] = actual.indexOfValue(name);
      if (indexes[i] < 0) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "SchemaDefinitionMapping.Error.FieldMissing", name, definitionName));
      }
    }
    return new SchemaDefinitionMapping(definitionName, declared, actual, indexes);
  }

  /** The number of fields in a mapped row. */
  public int size() {
    return indexes.length;
  }

  /**
   * The values of a query result row, in the order and types of the schema definition.
   *
   * @throws HopException when a value can't be converted to its declared type
   */
  public Object[] map(Object[] actualRow) throws HopException {
    Object[] row = new Object[indexes.length];
    for (int i = 0; i < indexes.length; i++) {
      IValueMeta target = declared.getValueMeta(i);
      IValueMeta source = actual.getValueMeta(indexes[i]);
      Object value = actualRow[indexes[i]];
      if (value == null || target.getType() == source.getType()) {
        row[i] = value;
        continue;
      }
      try {
        row[i] = target.convertData(source, value);
      } catch (HopValueException e) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "SchemaDefinitionMapping.Error.Conversion",
                target.getName(),
                definitionName,
                source.getTypeDesc(),
                target.getTypeDesc()),
            e);
      }
    }
    return row;
  }
}
