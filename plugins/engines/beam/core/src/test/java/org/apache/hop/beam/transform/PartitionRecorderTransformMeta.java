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

/** Test transform that passes rows on and notes, at the end of its input, what it saw. */
@Transform(
    id = PartitionRecorderTransformMeta.ID,
    name = "Partition recorder test transform",
    description = "Passes rows on and notes the partition it ran in",
    categoryDescription = "Testing")
public class PartitionRecorderTransformMeta
    extends BaseTransformMeta<PartitionRecorderTransform, PartitionRecorderTransformData> {
  public static final String ID = "PartitionRecorderTransform";
}
