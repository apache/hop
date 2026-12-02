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

package org.apache.hop.core.vectorstore;

/**
 * A metadata field of the records in a collection.
 *
 * @param name The name, normalized with {@link VectorStoreFields#normalizeName(String)}
 * @param type The type of the values
 * @param indexed True to index the field for filtering, on the stores that index fields
 */
public record VectorMetadataField(String name, VectorFieldType type, boolean indexed) {
  public VectorMetadataField {
    name = VectorStoreFields.normalizeName(name);
    type = type == null ? VectorFieldType.STRING : type;
  }
}
