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

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.source.SplitSourceReader;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Row;
import org.apache.spark.util.TaskCompletionListener;

/** Runs one Hop source split on a Spark task without materializing the split's rows. */
public record SparkSplitSourceFn(
    String transformName,
    String pluginId,
    String transformXml,
    List<SparkVariableValue> variableValues,
    String metastoreJson,
    String parentLogChannelId)
    implements FlatMapFunction<SourceSplit, Row> {

  @Override
  public Iterator<Row> call(SourceSplit split) throws Exception {
    SparkHop.init();
    IHopMetadataProvider metadataProvider = new SerializableMetadataProvider(metastoreJson);
    IVariables variables =
        HopMapPartitionsFn.workerVariables(
            variableValues, transformName, parentLogChannelId, HopMapPartitionsFn.partitionId());
    SplitRows rows =
        new SplitRows(
            SplitSourceReader.open(
                transformName, pluginId, transformXml, split, variables, metadataProvider));
    TaskContext task = TaskContext.get();
    if (task != null) {
      // A limit, downstream failure or cancellation may abandon the iterator before EOF.
      task.addTaskCompletionListener((TaskCompletionListener) context -> rows.close());
    }
    return rows;
  }

  private final class SplitRows implements Iterator<Row> {
    private final SplitSourceReader reader;
    private Row nextRow;
    private boolean closed;

    private SplitRows(SplitSourceReader reader) {
      this.reader = reader;
    }

    @Override
    public boolean hasNext() {
      if (closed) {
        return false;
      }
      if (nextRow != null) {
        return true;
      }
      try {
        if (reader.advance()) {
          // Use the reader's actual storage metadata (e.g. CSV lazy conversion).
          nextRow = HopSparkRowConverter.toSparkRow(reader.rowMeta(), reader.current());
          return true;
        }
      } catch (Exception failure) {
        closeAfterFailure(failure);
        throw new HopRuntimeException(
            "Error reading Spark source '" + transformName + "'", failure);
      } catch (Error failure) {
        closeAfterFailure(failure);
        throw failure;
      }
      close();
      return false;
    }

    @Override
    public Row next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      Row row = nextRow;
      nextRow = null;
      return row;
    }

    private void closeAfterFailure(Throwable failure) {
      try {
        close();
      } catch (RuntimeException | Error closeFailure) {
        failure.addSuppressed(closeFailure);
      }
    }

    private void close() {
      if (closed) {
        return;
      }
      closed = true;
      nextRow = null;
      reader.close();
    }
  }
}
