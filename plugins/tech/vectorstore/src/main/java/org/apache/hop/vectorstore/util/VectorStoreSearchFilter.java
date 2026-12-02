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
import org.apache.hop.core.vectorstore.VectorFieldType;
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

  // Injection descriptions are looked up in the messages of the transform's Meta class.
  @HopMetadataProperty(
      key = "field",
      injectionKey = "FIELD",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Filter.Field")
  private String fieldName;

  @HopMetadataProperty(
      key = "stream",
      injectionKey = "STREAM",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Filter.Stream")
  private String streamField;

  @HopMetadataProperty(
      key = "skip_if_empty",
      injectionKey = "SKIP_IF_EMPTY",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Filter.SkipIfEmpty")
  private boolean skipIfEmpty;

  /**
   * The type the field was stored with: the stream value is converted to it, so that the filter
   * finds the same records on every store. The type of the stream field when empty. Not used for
   * the document ID (text) and the chunk index (a number).
   */
  @HopMetadataProperty(
      key = "type",
      injectionKey = "TYPE",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Filter.Type")
  private VectorFieldType type;

  public VectorStoreSearchFilter() {}

  public VectorStoreSearchFilter(String fieldName, String streamField, boolean skipIfEmpty) {
    this(fieldName, streamField, skipIfEmpty, null);
  }

  public VectorStoreSearchFilter(
      String fieldName, String streamField, boolean skipIfEmpty, VectorFieldType type) {
    this.fieldName = fieldName;
    this.streamField = streamField;
    this.skipIfEmpty = skipIfEmpty;
    this.type = type;
  }

  public VectorStoreSearchFilter(VectorStoreSearchFilter source) {
    this(source.fieldName, source.streamField, source.skipIfEmpty, source.type);
  }
}
