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

import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * An atomic condition evaluated by Hop's own Condition.evaluate, as a Spark function: for
 * comparisons without an exact Spark expression (Hop's own compare rules, two types, a collator,
 * sorted descending, functions on fields). It gets the fields the condition names, as Hop values.
 */
class SparkHopCondition implements UDF1<Row, Boolean> {

  private final String conditionXml;
  private final String metasJson;

  private transient Condition condition;
  private transient IRowMeta rowMeta;

  private SparkHopCondition(String conditionXml, String metasJson) {
    this.conditionXml = conditionXml;
    this.metasJson = metasJson;
  }

  /**
   * The condition, without its negation (the caller negates), as a column that is true or false.
   *
   * @param left the metadata of the left field
   * @param right the metadata of the right field, or null for a constant or nothing
   */
  static Column column(Condition atomic, IValueMeta left, IValueMeta right) throws HopException {
    Condition condition = (Condition) atomic.clone();
    condition.setNegated(false);
    IRowMeta metas = new RowMeta();
    metas.addValueMeta(normal(left));
    if (right != null) {
      metas.addValueMeta(normal(right));
    }
    Column arguments =
        right == null
            ? functions.struct(SparkHopColumns.col(left.getName()).as("l"))
            : functions.struct(
                SparkHopColumns.col(left.getName()).as("l"),
                SparkHopColumns.col(right.getName()).as("r"));
    return functions
        .udf(
            new SparkHopCondition(condition.getXml(), JsonRowMeta.toJson(metas)),
            DataTypes.BooleanType)
        .apply(arguments);
  }

  private static IValueMeta normal(IValueMeta valueMeta) {
    IValueMeta copy = valueMeta.clone();
    copy.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    return copy;
  }

  @Override
  public Boolean call(Row arguments) throws Exception {
    if (condition == null) {
      condition = new Condition(conditionXml);
      rowMeta = JsonRowMeta.fromJson(metasJson);
    }
    Object[] row = new Object[rowMeta.size()];
    for (int i = 0; i < row.length; i++) {
      row[i] = HopSparkRowConverter.toHopValue(rowMeta.getValueMeta(i), arguments.get(i));
    }
    return condition.evaluate(rowMeta, row);
  }
}
