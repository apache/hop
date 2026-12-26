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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.BasePartitioner;
import org.apache.hop.pipeline.HashPartitionField;
import org.apache.hop.pipeline.HashPartitioner;
import org.apache.hop.pipeline.IPartitioner;
import org.apache.hop.pipeline.ModPartitioner;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class AssignPartitionFnTest {

  private static final PartitionSchema FOUR =
      new PartitionSchema("four", List.of("P1", "P2", "P3", "P4"));

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  private static IRowMeta rowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("customer"));
    rowMeta.addValueMeta(new ValueMetaInteger("day"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("amount"));
    return rowMeta;
  }

  /** The partitioner Beam builds from the id and XML gives every row the local partition. */
  private static void assertSamePartitionsAsLocally(IPartitioner local) throws Exception {
    BasePartitioner beam =
        AssignPartitionFn.createPartitioner(
            local.getId(), local.getXml(), FOUR.getPartitionIDs().size());
    IRowMeta rowMeta = rowMeta();
    for (long day = 0; day < 50; day++) {
      Object[] row = {"customer-" + (day % 7), day, BigDecimal.valueOf(day)};
      assertEquals(
          local.getPartition(new Variables(), rowMeta, row),
          beam.getPartition(new Variables(), rowMeta, row),
          "day " + day);
    }
  }

  @Test
  void remainderOfDivisionGivesTheLocalPartition() throws Exception {
    TransformPartitioningMeta partitioning = new TransformPartitioningMeta("ModPartitioner", FOUR);
    ((ModPartitioner) partitioning.getPartitioner()).setFieldName("day");

    assertSamePartitionsAsLocally(partitioning.getPartitioner());
  }

  @Test
  void hashOnFieldsGivesTheLocalPartition() throws Exception {
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta(HashPartitioner.ID, FOUR);
    HashPartitioner hash = (HashPartitioner) partitioning.getPartitioner();
    hash.getFields().add(new HashPartitionField("customer"));
    hash.getFields().add(new HashPartitionField("day"));

    assertSamePartitionsAsLocally(hash);
  }

  @Test
  void anotherPartitionerIsRefused() {
    assertThrows(HopException.class, () -> AssignPartitionFn.createPartitioner("Mirror", "", 4));
  }
}
