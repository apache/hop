/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.spark.pipeline.handler;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * What the handlers that combine whole inputs share (Append streams, Stream schema merge, Sorted
 * merge, Join rows): which inputs they have and how the rows of an input get the output's layout.
 */
final class SparkInputStreams {

  private SparkInputStreams() {}

  /**
   * Whether the transform reads exactly the transforms that have a hop to it, each once. With an
   * input it names but has no hop from, or the other way around, Hop's transform decides.
   */
  static boolean areItsHops(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, List<TransformMeta> inputs) {
    Set<TransformMeta> read = new HashSet<>(inputs);
    return !inputs.isEmpty()
        && read.size() == inputs.size()
        && read.equals(new HashSet<>(pipelineMeta.findPreviousTransforms(transformMeta, true)));
  }

  /** The same number of fields with the same names, in any case, and types in the same places. */
  static boolean sameLayout(IRowMeta one, IRowMeta other) {
    if (one.size() != other.size()) {
      return false;
    }
    for (int i = 0; i < one.size(); i++) {
      IValueMeta field = one.getValueMeta(i);
      IValueMeta otherField = other.getValueMeta(i);
      if (!field.getName().equalsIgnoreCase(otherField.getName())
          || field.getType() != otherField.getType()) {
        return false;
      }
    }
    return true;
  }

  /** The rows an input sends to the transform: a target stream when it has one for it. */
  static Dataset<Row> rows(
      Map<String, Dataset<Row>> transformDatasetMap,
      TransformMeta input,
      TransformMeta transformMeta,
      ILogChannel log)
      throws HopException {
    Dataset<Row> rows =
        HopPipelineMetaToSparkConverter.lookupPreviousDataset(
            transformDatasetMap, input, transformMeta, log);
    if (rows == null) {
      throw new HopException(
          "Transform '"
              + transformMeta.getName()
              + "' has no rows of its input '"
              + input.getName()
              + "'");
    }
    return rows;
  }

  /** The columns of an input as the fields of the output in the same places. */
  static List<Column> byPosition(Dataset<Row> rows, IRowMeta output) throws HopException {
    String[] columns = rows.columns();
    if (columns.length != output.size()) {
      throw new HopException(
          "The rows have the columns "
              + String.join(", ", columns)
              + " where the fields are "
              + String.join(", ", output.getFieldNames()));
    }
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < output.size(); i++) {
      IValueMeta field = output.getValueMeta(i);
      select.add(
          SparkHopColumns.carried(SparkHopColumns.col(columns[i]), field).as(field.getName()));
    }
    return select;
  }
}
