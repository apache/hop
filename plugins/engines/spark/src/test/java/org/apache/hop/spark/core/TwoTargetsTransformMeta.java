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
 *
 */

package org.apache.hop.spark.core;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.TransformIOMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transform.stream.Stream;
import org.apache.hop.pipeline.transform.stream.StreamIcon;

/**
 * Two targets with other fields each, as Pipeline executor has: (even) and (name, n), so the second
 * has more fields than the first, of other types.
 */
@Getter
@Setter
@Transform(
    id = TwoTargetsTransformMeta.ID,
    name = "Two targets test transform",
    description = "Writes other fields to each of its two targets",
    categoryDescription = "Testing")
public class TwoTargetsTransformMeta
    extends BaseTransformMeta<TwoTargetsTransform, TwoTargetsTransformData> {
  public static final String ID = "SparkTwoTargetsTestTransform";

  @HopMetadataProperty private String firstTarget;
  @HopMetadataProperty private String secondTarget;

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    if (nextTransform == null) {
      return;
    }
    if (nextTransform.getName().equals(firstTarget)) {
      inputRowMeta.clear();
      inputRowMeta.addValueMeta(new ValueMetaBoolean("even"));
    } else if (nextTransform.getName().equals(secondTarget)) {
      inputRowMeta.clear();
      inputRowMeta.addValueMeta(new ValueMetaString("name"));
      inputRowMeta.addValueMeta(new ValueMetaInteger("n"));
    }
  }

  @Override
  public ITransformIOMeta getTransformIOMeta() {
    ITransformIOMeta ioMeta = super.getTransformIOMeta(false);
    if (ioMeta == null) {
      ioMeta = new TransformIOMeta(true, true, false, false, false, false);
      ioMeta.addStream(
          new Stream(IStream.StreamType.TARGET, null, "first", StreamIcon.TARGET, firstTarget));
      ioMeta.addStream(
          new Stream(IStream.StreamType.TARGET, null, "second", StreamIcon.TARGET, secondTarget));
      setTransformIOMeta(ioMeta);
    }
    return ioMeta;
  }

  @Override
  public void searchInfoAndTargetTransforms(List<TransformMeta> transforms) {
    for (IStream stream : getTransformIOMeta().getTargetStreams()) {
      stream.setTransformMeta(TransformMeta.findTransform(transforms, stream.getSubject()));
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
