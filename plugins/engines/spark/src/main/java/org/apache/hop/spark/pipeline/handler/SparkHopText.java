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

package org.apache.hop.spark.pipeline.handler;

import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * The text Hop writes for a value, IValueMeta.getString without the field's own trim, then trimmed
 * as Const.trimToType does it, as a Spark function: for values whose text Spark can't write the
 * same way (dates, booleans, masks with currencies or percents) and for trims, which cost more as
 * regular expressions than in Hop's code.
 */
class SparkHopText implements UDF1<Row, String> {

  private final String metaJson;
  private final int trimType;
  private final boolean javaText;

  private transient IValueMeta valueMeta;

  private SparkHopText(String metaJson, int trimType, boolean javaText) {
    this.metaJson = metaJson;
    this.trimType = trimType;
    this.javaText = javaText;
  }

  /** The text of the column's non-null values; null stays null. */
  static Column column(Column value, IValueMeta valueMeta, int trimType) throws HopException {
    return column(value, valueMeta, trimType, false);
  }

  /**
   * Java's toString of the Hop value (getNativeDataType), as Add a checksum writes a value; null
   * stays null.
   */
  static Column javaText(Column value, IValueMeta valueMeta) throws HopException {
    return column(value, valueMeta, IValueMeta.TRIM_TYPE_NONE, true);
  }

  private static Column column(Column value, IValueMeta valueMeta, int trimType, boolean javaText)
      throws HopException {
    IValueMeta meta = valueMeta.clone();
    meta.setName("v");
    meta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    meta.setTrimType(IValueMeta.TRIM_TYPE_NONE);
    IRowMeta metas = new RowMeta();
    metas.addValueMeta(meta);
    return functions
        .udf(new SparkHopText(JsonRowMeta.toJson(metas), trimType, javaText), DataTypes.StringType)
        .apply(functions.struct(value.as("v")));
  }

  @Override
  public String call(Row value) throws Exception {
    if (valueMeta == null) {
      valueMeta = JsonRowMeta.fromJson(metaJson).getValueMeta(0);
    }
    Object hop = HopSparkRowConverter.toHopValue(valueMeta, value.get(0));
    if (hop == null) {
      return null;
    }
    if (javaText) {
      Object nativeValue = valueMeta.getNativeDataType(hop);
      return nativeValue == null ? null : nativeValue.toString();
    }
    return Const.trimToType(valueMeta.getString(hop), trimType);
  }
}
