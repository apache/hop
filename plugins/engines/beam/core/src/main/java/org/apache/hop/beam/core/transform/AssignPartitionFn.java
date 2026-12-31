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

package org.apache.hop.beam.core.transform;

import java.io.Serial;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.fn.RowKey;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.BasePartitioner;
import org.apache.hop.pipeline.DistributedPartitioning;
import org.apache.hop.pipeline.HashPartitioner;
import org.apache.hop.pipeline.ModPartitioner;
import org.apache.hop.pipeline.RebalancePartitioner;

/**
 * Gives every row the number of the partition it belongs to. Remainder of division and Hash on
 * fields compute it with the partitioner of the local engine, so a key gets the same partition
 * number there and on Beam. Rebalance deals the rows out in turn, from a random partition in every
 * worker, so that small bundles don't all start on the first partition.
 *
 * <p>The key is the partition number and the {@link RowKey} of the row: grouping on both first
 * brings the rows of a key together, as a sorted input gives them to a copy on the local engine.
 * The fields are the key of the transform when it has one, such as the group fields of Group by,
 * and otherwise the partitioning fields of Remainder of division and Hash on fields.
 */
public class AssignPartitionFn extends DoFn<HopRow, KV<KV<Integer, String>, HopRow>> {
  @Serial private static final long serialVersionUID = 1L;

  private final String transformName;
  private final String partitionerId;
  private final String partitionerXml;
  private final int nrPartitions;
  private final String inputRowMetaJson;
  private final RowKey transformKey;

  private transient BasePartitioner partitioner;
  private transient IRowMeta inputRowMeta;
  private transient IVariables variables;
  private transient long nextRow;
  private transient RowKey rowKey;

  /**
   * @param partitionerId the id of the partitioner: {@link ModPartitioner}, {@link HashPartitioner}
   *     or {@link RebalancePartitioner}
   * @param partitionerXml the partitioner's own XML, as {@code IPartitioner.getXml()} writes it
   * @param nrPartitions the number of partitions of the transform's partition schema
   * @param transformKey the key the transform needs its rows grouped on, or null
   */
  public AssignPartitionFn(
      String transformName,
      String partitionerId,
      String partitionerXml,
      int nrPartitions,
      String inputRowMetaJson,
      RowKey transformKey) {
    this.transformName = transformName;
    this.partitionerId = partitionerId;
    this.partitionerXml = partitionerXml;
    this.nrPartitions = nrPartitions;
    this.inputRowMetaJson = inputRowMetaJson;
    this.transformKey = transformKey;
  }

  /** The partitioner of a partitioner id, with the number of partitions set. */
  static BasePartitioner createPartitioner(String id, String xml, int nrPartitions)
      throws HopException {
    BasePartitioner partitioner =
        switch (id) {
          case "ModPartitioner" -> new ModPartitioner();
          case HashPartitioner.ID -> new HashPartitioner();
          case RebalancePartitioner.ID -> new RebalancePartitioner();
          default -> throw new HopException("Beam does not run partitioner '" + id + "'");
        };
    partitioner.setId(id);
    partitioner.loadXml(
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString("<partitioning>" + xml + "</partitioning>"), "partitioning"));
    // With the number set the partitioner doesn't look up the partition schema
    partitioner.setNrPartitions(nrPartitions);
    return partitioner;
  }

  @Setup
  public void setUp() {
    try {
      BeamHop.init();
      partitioner = createPartitioner(partitionerId, partitionerXml, nrPartitions);
      inputRowMeta = JsonRowMeta.fromJson(inputRowMetaJson);
      variables = new Variables();
      nextRow = ThreadLocalRandom.current().nextInt(nrPartitions);
      rowKey = transformKey;
      if (rowKey == null) {
        List<String> keyFields = DistributedPartitioning.keyFields(partitioner);
        rowKey = new RowKey(keyFields == null ? List.of() : keyFields, List.of());
      }
      rowKey.init(inputRowMeta);
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Unable to set up the partitioning of transform '" + transformName + "'", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext context) {
    HopRow row = context.element();
    try {
      int partitionNr =
          partitioner instanceof RebalancePartitioner
              ? (int) Math.floorMod(nextRow++, (long) nrPartitions)
              : partitioner.getPartition(variables, inputRowMeta, row.getRow());
      context.output(KV.of(KV.of(partitionNr, rowKey.text(row.getRow())), row));
    } catch (HopException e) {
      throw new HopRuntimeException(
          "Unable to find the partition of a row of transform '" + transformName + "'", e);
    }
  }
}
