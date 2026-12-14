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

/**
 * A value converted into another type by Hop's own IValueMeta.convertData, as a Spark function: the
 * value as Hop's rows hold it, converted, and back as Hop's Spark conversion of rows gives it.
 */
class SparkHopConversion implements UDF1<Row, Object> {

  private final String metasJson;

  /** From and to, made once per task from the JSON. */
  private transient IValueMeta[] metas;

  private SparkHopConversion(String metasJson) {
    this.metasJson = metasJson;
  }

  /** The column converted from one value metadata into the other, as Hop converts it. */
  static Column column(Column value, IValueMeta from, IValueMeta to) throws HopException {
    IRowMeta metas = new RowMeta();
    IValueMeta source = from.clone();
    source.setName("from");
    source.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    IValueMeta target = to.clone();
    target.setName("to");
    metas.addValueMeta(source);
    metas.addValueMeta(target);
    return functions
        .udf(new SparkHopConversion(JsonRowMeta.toJson(metas)), HopSparkRowConverter.toDataType(to))
        .apply(functions.struct(value.as("v")));
  }

  @Override
  public Object call(Row value) throws Exception {
    if (metas == null) {
      metas = JsonRowMeta.fromJson(metasJson).getValueMetaList().toArray(new IValueMeta[0]);
    }
    Object hop = HopSparkRowConverter.toHopValue(metas[0], value.get(0));
    return HopSparkRowConverter.toSparkValue(metas[1], metas[1].convertData(metas[0], hop));
  }
}
