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

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Declares its input fields followed by a field 'tag', and writes another layout: the tag first
 * ({@link #MODE_TAG_FIRST}), or no tag at all ({@link #MODE_NO_TAG}). Without input ({@link
 * #MODE_SOURCE}) it declares 'n' and 'tag' and writes {@link #SOURCE_ROWS} rows with the tag first.
 */
@Getter
@Setter
@Transform(
    id = WrittenLayoutTransformMeta.ID,
    name = "Written layout test transform",
    description = "Writes another layout than it declares",
    categoryDescription = "Testing")
public class WrittenLayoutTransformMeta
    extends BaseTransformMeta<WrittenLayoutTransform, WrittenLayoutTransformData> {
  public static final String ID = "SparkWrittenLayoutTestTransform";
  public static final String MODE_TAG_FIRST = "TAG_FIRST";
  public static final String MODE_NO_TAG = "NO_TAG";
  public static final String MODE_SOURCE = "SOURCE";
  public static final String N = "n";
  public static final int SOURCE_ROWS = 20;
  public static final String TAG = "tag";

  @HopMetadataProperty private String mode = MODE_TAG_FIRST;

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    if (MODE_SOURCE.equals(mode)) {
      ValueMetaInteger n = new ValueMetaInteger(N);
      n.setOrigin(name);
      inputRowMeta.addValueMeta(n);
    }
    ValueMetaString tag = new ValueMetaString(TAG);
    tag.setOrigin(name);
    inputRowMeta.addValueMeta(tag);
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
