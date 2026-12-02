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

/** A metadata field of the records a search returns, in an output field. */
@Getter
@Setter
public class VectorStoreReturnField {

  // Injection descriptions are looked up in the messages of the transform's Meta class.
  @HopMetadataProperty(
      key = "field",
      injectionKey = "FIELD",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Return.Field")
  private String fieldName;

  @HopMetadataProperty(
      key = "output",
      injectionKey = "OUTPUT",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Return.Output")
  private String outputField;

  @HopMetadataProperty(
      key = "type",
      injectionKey = "TYPE",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.Return.Type")
  private VectorFieldType type;

  public VectorStoreReturnField() {
    type = VectorFieldType.STRING;
  }

  public VectorStoreReturnField(String fieldName, String outputField, VectorFieldType type) {
    this.fieldName = fieldName;
    this.outputField = outputField;
    this.type = type;
  }

  public VectorStoreReturnField(VectorStoreReturnField source) {
    this(source.fieldName, source.outputField, source.type);
  }
}
