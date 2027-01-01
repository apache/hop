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
package org.apache.hop.pipeline.transform;

import java.io.Serializable;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;

/**
 * The readers a distributed engine runs for a transform without input: the same transform several
 * times at once, on any worker, each reading its own share of the source. The transform says how
 * many it can use, see {@link ITransformMeta#getSourceReaders(IVariables, int)}. A reader is to the
 * transform what a copy is on the local engine: it gets a copy number and the number of copies, and
 * decides with those what it reads.
 *
 * @param transformName the transform that reads
 * @param count the number of readers, 1 when one reader reads everything
 * @param partitionIds the partition of every reader when the transform has a partition schema and
 *     runs once per partition, else empty
 */
public record SourceReaders(String transformName, int count, ArrayList<String> partitionIds)
    implements Serializable {

  /**
   * @param transformMeta a transform without input
   * @param variables the variables of the run
   * @return the readers to run for it
   */
  public static SourceReaders of(TransformMeta transformMeta, IVariables variables)
      throws HopException {
    // Not a number, such as the flags of the Beam engines: one copy
    int copies = Math.max(1, transformMeta.getCopies(variables));
    int count = Math.max(1, transformMeta.getTransform().getSourceReaders(variables, copies));
    ArrayList<String> partitionIds = new ArrayList<>();
    if (transformMeta.isPartitioned()) {
      List<String> ids =
          transformMeta
              .getTransformPartitioningMeta()
              .getPartitionSchema()
              .calculatePartitionIds(variables);
      if (ids != null && ids.size() == count) {
        partitionIds.addAll(ids);
      }
    }
    return new SourceReaders(transformMeta.getName(), count, partitionIds);
  }

  /** Whether the engine runs several readers, or one that has to know its partition. */
  public boolean isAssigned() {
    return count > 1 || !partitionIds.isEmpty();
  }

  /**
   * @param nr the number of the reader, from 0
   */
  public Reader reader(int nr) {
    return new Reader(
        transformName, nr, count, partitionIds.isEmpty() ? null : partitionIds.get(nr));
  }

  /**
   * One of the readers.
   *
   * @param transformName the transform that reads
   * @param nr the number of the reader, from 0
   * @param count the number of readers
   * @param partitionId the partition it reads, or null
   */
  public record Reader(String transformName, int nr, int count, String partitionId) {

    /**
     * Makes the transform this reader. Before it initializes: a transform looks at its copy number
     * there. Does nothing for another transform.
     */
    public void assignTo(TransformMetaDataCombi combi) {
      if (!transformName.equals(combi.transformName)
          || !(combi.transform instanceof BaseTransform<?, ?> transform)) {
        return;
      }
      // The pipeline has its one instance already: this only says how many there are elsewhere
      combi.transformMeta.setCopies(count);
      transform.setCopy(nr);
      setVariables(transform);
    }

    /** The internal variables that tell the copies of a transform apart. */
    public void setVariables(IVariables transform) {
      transform.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, Integer.toString(nr));
      if (partitionId != null) {
        transform.setVariable(
            Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_NR, new DecimalFormat("000").format(nr));
        transform.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID, partitionId);
      }
    }
  }
}
