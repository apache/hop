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

package org.apache.hop.pipeline;

import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;

/**
 * The partitioning methods a distributed engine (native Spark, Beam) runs, and how a transform's
 * rows are placed: rows with the same key fields together, or spread evenly. The local engine runs
 * every partitioner itself.
 */
public final class DistributedPartitioning {

  /** The placement of a transform partitioned with the Rebalance partitioner. */
  public static final String REBALANCE = "rebalance";

  private DistributedPartitioning() {}

  /**
   * How the transform's rows are placed: {@code hash[fields]} or {@code rebalance}. Two transforms
   * with the same placement get the same rows together.
   *
   * @param engine the engine, for the message of a partitioning method it does not run
   * @throws HopException for a partitioning method other than Remainder of division, Hash on fields
   *     or Rebalance, or a key partitioner without a field
   */
  public static String placement(TransformMeta transformMeta, String engine) throws HopException {
    TransformPartitioningMeta partitioning = transformMeta.getTransformPartitioningMeta();
    IPartitioner partitioner = partitioning.getPartitioner();
    if (partitioning.getMethodType() == TransformPartitioningMeta.PARTITIONING_METHOD_SPECIAL) {
      if (partitioner instanceof RebalancePartitioner) {
        return REBALANCE;
      }
      List<String> fields = keyFields(partitioner);
      if (fields != null) {
        if (fields.isEmpty()) {
          throw new HopException(
              "Transform '" + transformMeta.getName() + "' is partitioned on no field");
        }
        return "hash" + fields;
      }
    }
    throw new HopException(
        "Transform '"
            + transformMeta.getName()
            + "' is partitioned with '"
            + partitioning.getMethodDescription()
            + "', which "
            + engine
            + " does not run: use Remainder of division, Hash on fields or Rebalance");
  }

  /** The fields a key partitioner hashes on, or null for another partitioner. */
  public static List<String> keyFields(IPartitioner partitioner) {
    if (partitioner instanceof ModPartitioner mod) {
      return StringUtils.isEmpty(mod.getFieldName()) ? List.of() : List.of(mod.getFieldName());
    }
    if (partitioner instanceof HashPartitioner hash) {
      return hash.getFieldNames();
    }
    return null;
  }
}
