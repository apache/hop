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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;

/** Which field of the input goes into which column of the table. */
@Getter
@Setter
@NoArgsConstructor
public class DuckDbBulkLoaderField {

  @HopMetadataProperty(
      key = "column",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_COLUMN)
  private String columnName;

  @HopMetadataProperty(
      key = "stream_field",
      hopMetadataPropertyType = HopMetadataPropertyType.STREAM_FIELD)
  private String streamField;

  public DuckDbBulkLoaderField(String columnName, String streamField) {
    this.columnName = columnName;
    this.streamField = streamField;
  }

  public DuckDbBulkLoaderField(DuckDbBulkLoaderField other) {
    this(other.columnName, other.streamField);
  }
}
