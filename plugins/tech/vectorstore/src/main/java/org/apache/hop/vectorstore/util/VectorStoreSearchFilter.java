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

package org.apache.hop.vectorstore.util;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.metadata.api.HopMetadataProperty;

/**
 * Only returns records where a field equals the value of a stream field. The field is the document
 * ID, the chunk index or a metadata field.
 *
 * <p>By default a filter always applies, so an empty stream value matches nothing. With {@link
 * #skipIfEmpty} set, the filter is left out for a row whose stream value is empty.
 */
@Getter
@Setter
public class VectorStoreSearchFilter {

  @HopMetadataProperty(key = "field", injectionKey = "FIELD")
  private String fieldName;

  @HopMetadataProperty(key = "stream", injectionKey = "STREAM")
  private String streamField;

  @HopMetadataProperty(key = "skip_if_empty", injectionKey = "SKIP_IF_EMPTY")
  private boolean skipIfEmpty;

  public VectorStoreSearchFilter() {}

  public VectorStoreSearchFilter(String fieldName, String streamField, boolean skipIfEmpty) {
    this.fieldName = fieldName;
    this.streamField = streamField;
    this.skipIfEmpty = skipIfEmpty;
  }

  public VectorStoreSearchFilter(VectorStoreSearchFilter source) {
    this(source.fieldName, source.streamField, source.skipIfEmpty);
  }
}
