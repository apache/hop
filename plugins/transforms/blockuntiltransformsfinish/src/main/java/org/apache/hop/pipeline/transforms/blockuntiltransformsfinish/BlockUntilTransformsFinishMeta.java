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

package org.apache.hop.pipeline.transforms.blockuntiltransformsfinish;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.PipelineMeta.PipelineType;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

@Transform(
    id = "BlockUntilTransformsFinish",
    image = "blockinguntiltransformsfinish.svg",
    name = "i18n::BlockUntilTransformsFinish.Name",
    description = "i18n::BlockUntilTransformsFinish.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Flow",
    keywords = "i18n::BlockUntilTransformsFinishMeta.keyword",
    documentationUrl = "/pipeline/transforms/blockuntiltransformsfinish.html",
    // Must match SparkConst.PLUGIN_ID — do not import engines-spark from transform modules.
    excludedEngines = {"SparkPipelineEngine"})
public class BlockUntilTransformsFinishMeta
    extends BaseTransformMeta<BlockUntilTransformsFinish, BlockUntilTransformsFinishData>
    implements BufferDeadlockCapabilities {

  private static final Class<?> PKG = BlockUntilTransformsFinishMeta.class;

  @HopMetadataProperty(groupKey = "transforms", key = "transform")
  private List<BlockingTransform> blockingTransforms;

  public BlockUntilTransformsFinishMeta() {
    blockingTransforms = new ArrayList<>();
  }

  @Override
  public InputMode bufferInputMode() {
    return InputMode.COORDINATED;
  }

  @Override
  public boolean bufferWaitsBeforeReading() {
    return true;
  }

  @Override
  public List<String> bufferCompletionDependencies() {
    return blockingTransforms == null
        ? null
        : blockingTransforms.stream().map(BlockingTransform::getName).toList();
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    CheckResult cr;

    if (prev == null || prev.isEmpty()) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_WARNING,
              BaseMessages.getString(
                  PKG, "BlockUntilTransformsFinishMeta.CheckResult.NotReceivingFields"),
              transformMeta);
    } else {
      if (!blockingTransforms.isEmpty()) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_OK,
                BaseMessages.getString(
                    PKG, "BlockUntilTransformsFinishMeta.CheckResult.AllTransformsFound"),
                transformMeta);
      } else {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_WARNING,
                BaseMessages.getString(
                    PKG, "BlockUntilTransformsFinishMeta.CheckResult.NoTransformsEntered"),
                transformMeta);
      }
    }
    remarks.add(cr);

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "BlockUntilTransformsFinishMeta.CheckResult.TransformRecevingData2"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG,
                  "BlockUntilTransformsFinishMeta.CheckResult.NoInputReceivedFromOtherTransforms"),
              transformMeta);
    }
    remarks.add(cr);
  }

  @Override
  public PipelineType[] getSupportedPipelineTypes() {
    return new PipelineType[] {
      PipelineType.Normal,
    };
  }

  /**
   * Gets blockingTransforms
   *
   * @return value of blockingTransforms
   */
  public List<BlockingTransform> getBlockingTransforms() {
    return blockingTransforms;
  }

  /**
   * @param blockingTransforms The blockingTransforms to set
   */
  public void setBlockingTransforms(List<BlockingTransform> blockingTransforms) {
    this.blockingTransforms = blockingTransforms;
  }
}
