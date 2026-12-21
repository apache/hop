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

import org.apache.hop.core.annotations.Transform;
import org.apache.hop.pipeline.transform.BaseTransformMeta;

/** Test transform that holds its rows and writes them when the bundle ends. */
@Transform(
    id = BundleEndWriterTransformMeta.ID,
    name = "Bundle end writer test transform",
    description = "Writes the rows it holds when the bundle ends",
    categoryDescription = "Testing")
public class BundleEndWriterTransformMeta
    extends BaseTransformMeta<BundleEndWriterTransform, BundleEndWriterTransformData> {
  public static final String ID = "BeamBundleEndWriterTestTransform";
}
