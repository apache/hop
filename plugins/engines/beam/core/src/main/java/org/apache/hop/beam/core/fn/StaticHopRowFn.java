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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.Date;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.pipeline.Pipeline;

/**
 * Passes on the same row for every element. The row travels to the workers in Hop's binary row
 * format, which keeps every value as it is: a text form would turn a Boolean, a Binary or a Date
 * into another value.
 */
public class StaticHopRowFn extends DoFn<KV<byte[], byte[]>, HopRow> {

  private final String transformName;
  private final String rowMetaJson;
  private final String rowData;
  private final boolean neverEnding;
  private final int currentTimeFieldIndex;
  private final int previousTimeFieldIndex;

  private transient RowMetaAndData rowMetaAndData;
  private transient Counter writtenCounter;
  private transient Date previousDate;

  public StaticHopRowFn(
      String transformName,
      String rowMetaJson,
      String rowData,
      boolean neverEnding,
      int currentTimeFieldIndex,
      int previousTimeFieldIndex) {
    this.transformName = transformName;
    this.rowMetaJson = rowMetaJson;
    this.rowData = rowData;
    this.neverEnding = neverEnding;
    this.currentTimeFieldIndex = currentTimeFieldIndex;
    this.previousTimeFieldIndex = previousTimeFieldIndex;
  }

  /** The row in Hop's binary row format, as text. */
  public static String encodeRow(IRowMeta rowMeta, Object[] row) throws HopException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      rowMeta.writeData(out, row);
    } catch (IOException e) {
      throw new HopException("Unable to encode the row", e);
    }
    return Base64.getEncoder().encodeToString(bytes.toByteArray());
  }

  /** The row {@link #encodeRow} encoded. */
  public static Object[] decodeRow(IRowMeta rowMeta, String encoded) throws HopException {
    try (DataInputStream in =
        new DataInputStream(new ByteArrayInputStream(Base64.getDecoder().decode(encoded)))) {
      return rowMeta.readData(in);
    } catch (IOException e) {
      throw new HopException("Unable to decode the row", e);
    }
  }

  @Setup
  public void setUp() {
    try {
      writtenCounter = Metrics.counter(Pipeline.METRIC_NAME_WRITTEN, transformName);

      // Initialize Hop Beam
      //
      BeamHop.init();

      IRowMeta rowMeta = JsonRowMeta.fromJson(rowMetaJson);
      rowMetaAndData = new RowMetaAndData(rowMeta, decodeRow(rowMeta, rowData));

      Metrics.counter(org.apache.hop.pipeline.Pipeline.METRIC_NAME_INIT, transformName).inc();
    } catch (Exception e) {
      Metrics.counter(org.apache.hop.pipeline.Pipeline.METRIC_NAME_ERROR, transformName).inc();
      throw new HopRuntimeException(
          "Error in setup of converting row generator row into Hop rows", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext processContext) {
    // Ignore the actual element here, we provide our own data driver
    //
    processContext.element();

    try {
      IRowMeta rowMeta = rowMetaAndData.getRowMeta();
      Object[] rowData = rowMetaAndData.getData();
      Object[] rowCopy = rowMeta.cloneRow(rowData);

      if (neverEnding) {

        Date currentDate = new Date();

        if (currentTimeFieldIndex >= 0) {
          rowCopy[currentTimeFieldIndex] = currentDate;
        }
        if (previousTimeFieldIndex >= 0) {
          rowCopy[previousTimeFieldIndex] = previousDate;
        }
        previousDate = currentDate;
      }

      processContext.output(new HopRow(rowCopy));
      writtenCounter.inc();
    } catch (HopException e) {
      throw new HopRuntimeException("Unable to create copy of row", e);
    }
  }
}
