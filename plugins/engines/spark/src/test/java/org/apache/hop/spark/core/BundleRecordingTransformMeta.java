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

import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Test transform that adds to every row whether it ran as a parallel copy and in bundles. Without
 * an input it writes one row.
 */
@Transform(
    id = BundleRecordingTransformMeta.ID,
    name = "Bundle recording test transform",
    description = "Adds whether it runs as a parallel copy and in bundles",
    categoryDescription = "Testing")
public class BundleRecordingTransformMeta
    extends BaseTransformMeta<BundleRecordingTransform, BundleRecordingTransformData> {
  public static final String ID = "SparkBundleRecordingTestTransform";
  public static final String PARALLEL_COPY = "parallelCopy";
  public static final String BUNDLED = "bundled";

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    inputRowMeta.addValueMeta(withOrigin(new ValueMetaBoolean(PARALLEL_COPY), name));
    inputRowMeta.addValueMeta(withOrigin(new ValueMetaBoolean(BUNDLED), name));
  }

  private static ValueMetaBoolean withOrigin(ValueMetaBoolean valueMeta, String origin) {
    valueMeta.setOrigin(origin);
    return valueMeta;
  }
}
