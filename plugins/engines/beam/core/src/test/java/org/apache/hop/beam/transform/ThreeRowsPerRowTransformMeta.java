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
package org.apache.hop.beam.transform;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.pipeline.transform.BaseTransformMeta;

/**
 * Test transform with the plugin id of Get XML data, a reader fed by a field: with its source in a
 * field, Beam runs it once per bundle.
 */
@Transform(
    id = ThreeRowsPerRowTransformMeta.ID,
    name = "Three rows per row test transform",
    description = "Writes every input row three times, one per call",
    categoryDescription = "Testing")
@Getter
@Setter
public class ThreeRowsPerRowTransformMeta
    extends BaseTransformMeta<ThreeRowsPerRowTransform, ThreeRowsPerRowTransformData> {
  public static final String ID = "getXMLData";

  /** The source is in a field, as Get XML data stores it. */
  @HopMetadataProperty(key = "IsInFields")
  private boolean inFields = true;

  /** Sets an error at the end of a bundle, without throwing, as a transform that only logs it. */
  @HopMetadataProperty(key = "fail_at_bundle_end")
  private boolean failingAtBundleEnd;

  /** How many times it writes every input row. */
  @HopMetadataProperty(key = "rows_per_row")
  private int rowsPerRow = 3;
}
