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
 * Test transform with the plugin id of Text file input, a reader fed by a field: when it accepts
 * file names from an input, Beam runs it once per bundle.
 */
@Transform(
    id = ReadAheadTransformMeta.ID,
    name = "Read ahead test transform",
    description = "Reads all input rows before it writes them",
    categoryDescription = "Testing")
@Getter
@Setter
public class ReadAheadTransformMeta
    extends BaseTransformMeta<ReadAheadTransform, ReadAheadTransformData> {
  public static final String ID = "TextFileInput2";

  /** File names come from an input, as Text file input stores it. */
  @HopMetadataProperty(key = "accept_filenames")
  private boolean acceptingFilenames = true;

  /** Numbers its rows, as Text file input stores it: Beam then runs it on the whole stream. */
  @HopMetadataProperty(key = "rownum")
  private boolean numberingRows;

  /** Sends the rows with an odd id to the error hop. */
  @HopMetadataProperty(key = "error_odd_ids")
  private boolean sendingOddIdsToErrors;

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
