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

package org.apache.hop.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class DistributedPartitioningTest {

  private static TransformMeta partitioned(String method) throws HopException {
    TransformMeta transformMeta = new TransformMeta("partitioned", new DummyMeta());
    transformMeta.setTransformPartitioningMeta(
        new TransformPartitioningMeta(
            method, new PartitionSchema("static3", List.of("P1", "P2", "P3"))));
    return transformMeta;
  }

  @Test
  void remainderOfDivisionPlacesOnItsField() throws Exception {
    TransformMeta transformMeta = partitioned("ModPartitioner");
    ((ModPartitioner) transformMeta.getTransformPartitioningMeta().getPartitioner())
        .setFieldName("id");

    assertEquals("hash[id]", DistributedPartitioning.placement(transformMeta, "Beam"));
  }

  @Test
  void hashOnFieldsPlacesOnAllItsFields() throws Exception {
    TransformMeta transformMeta = partitioned(HashPartitioner.ID);
    HashPartitioner hash =
        (HashPartitioner) transformMeta.getTransformPartitioningMeta().getPartitioner();
    hash.getFields().add(new HashPartitionField("customer"));
    hash.getFields().add(new HashPartitionField("day"));

    assertEquals("hash[customer, day]", DistributedPartitioning.placement(transformMeta, "Beam"));
  }

  @Test
  void rebalanceSpreadsTheRows() throws Exception {
    assertEquals(
        DistributedPartitioning.REBALANCE,
        DistributedPartitioning.placement(partitioned(RebalancePartitioner.ID), "Beam"));
  }

  @Test
  void aKeyPartitionerWithoutAFieldIsRefused() throws Exception {
    HopException refused =
        assertThrows(
            HopException.class,
            () -> DistributedPartitioning.placement(partitioned("ModPartitioner"), "Beam"));

    assertTrue(refused.getMessage().contains("partitioned on no field"), refused.getMessage());
  }

  @Test
  void anotherMethodIsRefusedNamingTheEngine() throws Exception {
    HopException refused =
        assertThrows(
            HopException.class,
            () -> DistributedPartitioning.placement(partitioned("Mirror"), "Beam"));

    assertTrue(refused.getMessage().contains("which Beam does not run"), refused.getMessage());
  }

  @Test
  void onlyKeyPartitionersHaveKeyFields() throws Exception {
    assertNull(
        DistributedPartitioning.keyFields(
            partitioned(RebalancePartitioner.ID).getTransformPartitioningMeta().getPartitioner()));
    assertEquals(List.of(), DistributedPartitioning.keyFields(new ModPartitioner()));
  }
}
