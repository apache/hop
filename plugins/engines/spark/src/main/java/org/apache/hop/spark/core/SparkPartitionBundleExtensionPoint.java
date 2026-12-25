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

package org.apache.hop.spark.core;

import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformInitThread;
import org.apache.hop.spark.util.SparkConst;

/**
 * Marks the transforms of a pipeline that runs on a Spark partition, a mini-pipeline or a pipeline
 * one of its transforms starts, as {@link ITransformData#isBundled() running in bundles}, numbered
 * after the partition, before they initialize: {@code batchComplete()} ends the partition's rows,
 * not the input, and the engine reports lineage and result files.
 *
 * <p>When the transform runs on every partition ({@link SparkConst#VAR_PARALLEL_COPY} is Y), the
 * pipeline also gets the partition as {@code Pipeline.getEngineBundleNr()}: its transforms are
 * {@link org.apache.hop.pipeline.transform.BaseTransform#isParallelCopy() parallel copies}, and
 * writers such as Text file output add {@code _<transform id>_<bundle>} to their file name, so the
 * partitions do not write one file. They open the file in {@code init()}, so this happens before. A
 * transform that runs once, on one partition, keeps the file name it was given. {@code
 * Internal.Transform.CopyNr} stays the transform's own copy number, 0: {@code BaseTransform.init()}
 * sets it. Only pipelines whose variables carry {@link SparkConst#VAR_PARTITION_NR} are touched:
 * the local engine never sets it.
 */
@ExtensionPoint(
    id = "SparkPartitionBundleExtensionPoint",
    extensionPointId = "TransformBeforeInitialize",
    description = "Native Spark: a transform on a Spark partition writes its own files")
public class SparkPartitionBundleExtensionPoint implements IExtensionPoint<TransformInitThread> {

  @Override
  public void callExtensionPoint(ILogChannel log, IVariables pipeline, TransformInitThread thread) {
    if (pipeline == null || thread == null || thread.getCombi() == null) {
      return;
    }
    String partition = pipeline.getVariable(SparkConst.VAR_PARTITION_NR);
    ITransformData data = thread.getCombi().data;
    if (StringUtils.isEmpty(partition) || data == null) {
      return;
    }
    int partitionNr = Integer.parseInt(partition);
    data.setBundled(true);
    data.setBundleNr(partitionNr);
    if (pipeline instanceof Pipeline runningPipeline
        && runningPipeline.getEngineBundleNr() == null
        && "Y".equals(pipeline.getVariable(SparkConst.VAR_PARALLEL_COPY))) {
      runningPipeline.setEngineBundleNr(partitionNr);
    }
  }
}
