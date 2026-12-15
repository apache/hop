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
 * The number Hop reads from a value, IValueMeta.getNumber. Spark converts numbers, booleans (1 and
 * 0) and dates (milliseconds) itself. Any other type goes through Hop's own code as a Spark
 * function: a String is read with the mask, symbols and trim type of its field.
 */
class SparkHopNumber implements UDF1<Row, Double> {

  private final String metaJson;

  private transient IValueMeta valueMeta;

  private SparkHopNumber(String metaJson) {
    this.metaJson = metaJson;
  }

  /** The numbers of the column's values; null stays null. */
  static Column column(Column value, IValueMeta valueMeta) throws HopException {
    switch (valueMeta.getType()) {
      case IValueMeta.TYPE_NUMBER,
      IValueMeta.TYPE_INTEGER,
      IValueMeta.TYPE_BIGNUMBER,
      IValueMeta.TYPE_BOOLEAN:
        return value.cast(DataTypes.DoubleType);
      case IValueMeta.TYPE_DATE:
        return functions.unix_millis(value).cast(DataTypes.DoubleType);
      default:
        IValueMeta meta = valueMeta.clone();
        meta.setName("v");
        meta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
        IRowMeta metas = new RowMeta();
        metas.addValueMeta(meta);
        return functions
            .udf(new SparkHopNumber(JsonRowMeta.toJson(metas)), DataTypes.DoubleType)
            .apply(functions.struct(value.as("v")));
    }
  }

  @Override
  public Double call(Row value) throws Exception {
    if (valueMeta == null) {
      valueMeta = JsonRowMeta.fromJson(metaJson).getValueMeta(0);
    }
    Object hop = HopSparkRowConverter.toHopValue(valueMeta, value.get(0));
    return hop == null ? null : valueMeta.getNumber(hop);
  }
}
