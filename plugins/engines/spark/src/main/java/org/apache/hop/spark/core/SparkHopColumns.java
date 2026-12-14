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

package org.apache.hop.spark.core;

import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Spark columns that follow Hop's value rules, for the transforms that run as Spark code instead of
 * Hop transforms: Hop's idea of null and the Spark type a Hop field travels as.
 */
public final class SparkHopColumns {

  private SparkHopColumns() {}

  /** The column of a field, whatever characters its name has. */
  public static Column col(String name) {
    return functions.col("`" + name.replace("`", "``") + "`");
  }

  /** Whether an empty string is null, as Hop has it unless HOP_EMPTY_STRING_DIFFERS_FROM_NULL. */
  public static boolean emptyStringIsNull() {
    return !"Y"
        .equalsIgnoreCase(
            Const.NVL(System.getProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "N"), "N"));
  }

  /** Hop's null test: for a String field an empty string is null too. */
  public static Column isNull(Column column, IValueMeta valueMeta) {
    if (valueMeta.isString() && emptyStringIsNull()) {
      return column.isNull().or(column.equalTo(""));
    }
    return column.isNull();
  }

  /** The column as the Spark type the field travels as. */
  public static Column as(Column column, IValueMeta valueMeta) throws HopException {
    return column.cast(HopSparkRowConverter.toDataType(valueMeta));
  }

  /** A Hop value of the field as a Spark literal of the field's Spark type; null stays null. */
  public static Column literal(IValueMeta valueMeta, Object hopValue) throws HopException {
    Object sparkValue =
        hopValue == null ? null : HopSparkRowConverter.toSparkValue(valueMeta, hopValue);
    return as(functions.lit(sparkValue), valueMeta);
  }

  /**
   * The row layout with every field in normal storage: on Spark every value travels in normal
   * storage, whatever a lazily converting source (CSV input with lazy conversion) declares, and
   * Hop's own value methods (isNull, convertData) would read a String as bytes otherwise.
   */
  public static IRowMeta normal(IRowMeta rowMeta) {
    IRowMeta normal = rowMeta.clone();
    for (IValueMeta valueMeta : normal.getValueMetaList()) {
      valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    }
    return normal;
  }
}
