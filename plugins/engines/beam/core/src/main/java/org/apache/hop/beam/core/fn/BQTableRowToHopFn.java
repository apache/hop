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

package org.apache.hop.beam.core.fn;

import com.google.api.services.bigquery.model.TableRow;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.transforms.bigquery.BQValues;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the BigQuery rows of {@code BigQueryIO.readTableRows()} into Hop rows, with the same value
 * conversion as the local engine ({@link BQValues}).
 *
 * <p>BigQueryIO.read(parseFn) would put a Hop function inside the BigQuery source. On the Direct
 * runner that source is decoded by a class loader that can't see the Beam plugin, and the read
 * fails. The source of readTableRows() only holds Beam classes, and this DoFn is decoded like every
 * other Hop DoFn.
 */
public class BQTableRowToHopFn extends DoFn<TableRow, HopRow> {

  private final String transformName;
  private final String rowMetaJson;
  private final List<String> columnNames;

  private transient Counter inputCounter;
  private transient Counter writtenCounter;
  private transient IRowMeta rowMeta;

  private static final Logger LOG = LoggerFactory.getLogger(BQTableRowToHopFn.class);

  /**
   * @param transformName the transform, for the counters
   * @param rowMetaJson the Hop row the transform outputs
   * @param columnNames the BigQuery column of each field of that row
   */
  public BQTableRowToHopFn(String transformName, String rowMetaJson, List<String> columnNames) {
    this.transformName = transformName;
    this.rowMetaJson = rowMetaJson;
    this.columnNames = List.copyOf(columnNames);
  }

  @Setup
  public void setUp() {
    try {
      inputCounter = Metrics.counter(Pipeline.METRIC_NAME_INPUT, transformName);
      writtenCounter = Metrics.counter(Pipeline.METRIC_NAME_WRITTEN, transformName);
      BeamHop.init();
      rowMeta = JsonRowMeta.fromJson(rowMetaJson);
      if (rowMeta.size() != columnNames.size()) {
        throw new IllegalStateException(
            rowMeta.size() + " output fields for " + columnNames.size() + " BigQuery columns");
      }
      Metrics.counter(Pipeline.METRIC_NAME_INIT, transformName).inc();
    } catch (Exception e) {
      Metrics.counter(Pipeline.METRIC_NAME_ERROR, transformName).inc();
      throw new HopRuntimeException(
          "Error in setup of converting BigQuery rows of '" + transformName + "'", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    try {
      inputCounter.inc();
      context.output(new HopRow(toHopRow(context.element())));
      writtenCounter.inc();
    } catch (Exception e) {
      Metrics.counter(Pipeline.METRIC_NAME_ERROR, transformName).inc();
      LOG.error("Error converting a BigQuery row of '{}': {}", transformName, e.getMessage());
      throw new HopRuntimeException(
          "Error converting a BigQuery row of '" + transformName + "' into a Hop row", e);
    }
  }

  Object[] toHopRow(TableRow tableRow) throws Exception {
    Object[] row = new Object[rowMeta.size()];
    for (int i = 0; i < row.length; i++) {
      String column = columnNames.get(i);
      row[i] = BQValues.toHop(rowMeta.getValueMeta(i).getType(), get(tableRow, column), column);
    }
    return row;
  }

  /** BigQuery column names ignore case. A NULL value is missing from the row. */
  private static Object get(TableRow tableRow, String column) {
    Object value = tableRow.get(column);
    if (value == null && !tableRow.containsKey(column)) {
      for (Map.Entry<String, Object> entry : tableRow.entrySet()) {
        if (entry.getKey().equalsIgnoreCase(column)) {
          return entry.getValue();
        }
      }
    }
    return value;
  }
}
