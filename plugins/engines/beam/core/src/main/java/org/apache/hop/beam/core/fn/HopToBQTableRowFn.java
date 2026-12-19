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
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.transforms.bigquery.BQValues;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HopToBQTableRowFn implements SerializableFunction<HopRow, TableRow> {

  private final String counterName;
  private final String rowMetaJson;
  private final boolean loadJob;

  private transient IRowMeta rowMeta;
  private transient Counter initCounter;
  private transient Counter readCounter;
  private transient Counter outputCounter;
  private transient Counter errorCounter;

  // Log and count parse errors.
  private static final Logger LOG = LoggerFactory.getLogger(HopToBQTableRowFn.class);

  /**
   * @param counterName the transform name, for the metrics
   * @param rowMetaJson the layout of the Hop rows
   * @param loadJob true when BigQuery loads the rows with a load job (FILE_LOADS), false for
   *     streaming inserts. A load job needs a JSON value as an object, a streaming insert as text.
   */
  public HopToBQTableRowFn(String counterName, String rowMetaJson, boolean loadJob) {
    this.counterName = counterName;
    this.rowMetaJson = rowMetaJson;
    this.loadJob = loadJob;
  }

  @Override
  public TableRow apply(HopRow inputRow) {

    try {
      if (rowMeta == null) {
        readCounter = Metrics.counter(Pipeline.METRIC_NAME_READ, counterName);
        outputCounter = Metrics.counter(Pipeline.METRIC_NAME_OUTPUT, counterName);
        errorCounter = Metrics.counter(Pipeline.METRIC_NAME_ERROR, counterName);

        // Initialize Hop Beam
        //
        BeamHop.init();
        rowMeta = JsonRowMeta.fromJson(rowMetaJson);

        Metrics.counter(Pipeline.METRIC_NAME_INIT, counterName).inc();
      }

      readCounter.inc();

      TableRow tableRow = new TableRow();
      for (int i = 0; i < rowMeta.size(); i++) {
        IValueMeta valueMeta = rowMeta.getValueMeta(i);
        // The same values as the local engine
        Object hopValue = inputRow.getRow()[i];
        Object value =
            loadJob
                ? BQValues.toBigQueryForLoadJob(valueMeta, hopValue)
                : BQValues.toBigQuery(valueMeta, hopValue);
        if (value != null) {
          tableRow.put(valueMeta.getName(), value);
        }
      }

      // Pass the row to the process context
      //
      outputCounter.inc();

      return tableRow;

    } catch (Exception e) {
      errorCounter.inc();
      LOG.info("Conversion error HopRow to BigQuery TableRow : " + e.getMessage());
      throw new HopRuntimeException("Error converting HopRow to BigQuery TableRow", e);
    }
  }
}
