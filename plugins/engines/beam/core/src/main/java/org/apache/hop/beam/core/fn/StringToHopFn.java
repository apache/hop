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

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.database.FastValueParser;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.Pipeline;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class StringToHopFn extends DoFn<String, HopRow> {

  private final String transformName;
  private final String rowMetaJson;
  private final String separator;

  private transient Counter inputCounter;
  private transient Counter writtenCounter;

  // Log and count parse errors.
  private static final Logger LOG = LoggerFactory.getLogger(StringToHopFn.class);

  private transient IRowMeta rowMeta;

  /**
   * The string value each field converts from, one per field: built once. Building a value meta per
   * value and row took about 80% of the parse time.
   */
  private transient IValueMeta[] sourceMetas;

  /** Per field: converts the usual text without the JDK formats, or null. */
  private transient FastValueParser[] fastParsers;

  public StringToHopFn(String transformName, String rowMetaJson, String separator) {
    this.transformName = transformName;
    this.rowMetaJson = rowMetaJson;
    this.separator = separator;
  }

  @Setup
  public void setUp() {
    try {
      inputCounter = Metrics.counter(Pipeline.METRIC_NAME_INPUT, transformName);
      writtenCounter = Metrics.counter(Pipeline.METRIC_NAME_WRITTEN, transformName);

      // Initialize Hop Beam
      //
      BeamHop.init();
      rowMeta = JsonRowMeta.fromJson(rowMetaJson);
      sourceMetas = new IValueMeta[rowMeta.size()];
      for (int i = 0; i < sourceMetas.length; i++) {
        sourceMetas[i] = new ValueMetaString("SourceString");
        sourceMetas[i].setConversionMask(rowMeta.getValueMeta(i).getConversionMask());
      }
      fastParsers = new FastValueParser[sourceMetas.length];
      for (int i = 0; i < sourceMetas.length; i++) {
        fastParsers[i] = FastValueParser.forConversion(rowMeta.getValueMeta(i), sourceMetas[i]);
      }

      Metrics.counter(Pipeline.METRIC_NAME_INIT, transformName).inc();
    } catch (Exception e) {
      Metrics.counter(Pipeline.METRIC_NAME_ERROR, transformName).inc();
      LOG.error("Error in setup of converting input data into Hop rows : " + e.getMessage());
      throw new HopRuntimeException("Error in setup of converting input data into Hop rows", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext processContext) {

    try {

      String inputString = processContext.element();
      inputCounter.inc();

      String[] components = inputString.split(separator, -1);

      // TODO: implement enclosure in FileDefinition
      //

      Object[] row = new Object[rowMeta.size()];
      int index = 0;
      while (index < rowMeta.size() && index < components.length) {
        String sourceString = components[index];
        FastValueParser fastParser = fastParsers[index];
        Object value = fastParser == null ? null : fastParser.parse(sourceString);
        if (value != null) {
          row[index] = value;
          index++;
          continue;
        }
        IValueMeta valueMeta = rowMeta.getValueMeta(index);
        try {
          row[index] =
              valueMeta.convertDataFromString(
                  sourceString, sourceMetas[index], null, null, IValueMeta.TRIM_TYPE_NONE);
        } catch (HopValueException ve) {
          throw new HopException(
              "Unable to convert value '"
                  + sourceString
                  + "' to value : "
                  + valueMeta.toStringMeta(),
              ve);
        }
        index++;
      }

      // Pass the row to the process context
      //
      processContext.output(new HopRow(row));
      writtenCounter.inc();

    } catch (Exception e) {
      Metrics.counter(Pipeline.METRIC_NAME_ERROR, transformName).inc();
      LOG.error(
          "Error converting input data into Hop rows "
              + processContext.element()
              + ", "
              + e.getMessage());
      throw new HopRuntimeException("Error converting input data into Hop rows", e);
    }
  }
}
