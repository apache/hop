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

/** Stores the value of a stream field as a metadata field of the records. */
@Getter
@Setter
public class VectorStoreFieldMapping {

  // Injection descriptions are looked up in the messages of the transform's Meta class.
  @HopMetadataProperty(
      key = "field",
      injectionKey = "FIELD",
      injectionKeyDescription = "VectorStoreUpsertMeta.Injection.FIELD")
  private String fieldName;

  @HopMetadataProperty(
      key = "stream",
      injectionKey = "STREAM",
      injectionKeyDescription = "VectorStoreUpsertMeta.Injection.STREAM")
  private String streamField;

  /** Index the field for filtering, on the vector stores that index fields. */
  @HopMetadataProperty(
      key = "indexed",
      injectionKey = "INDEXED",
      injectionKeyDescription = "VectorStoreUpsertMeta.Injection.INDEXED")
  private boolean indexed;

  public VectorStoreFieldMapping() {}

  public VectorStoreFieldMapping(String fieldName, String streamField, boolean indexed) {
    this.fieldName = fieldName;
    this.streamField = streamField;
    this.indexed = indexed;
  }

  public VectorStoreFieldMapping(VectorStoreFieldMapping source) {
    this(source.fieldName, source.streamField, source.indexed);
  }
}
