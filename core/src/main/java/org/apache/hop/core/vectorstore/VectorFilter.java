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
 * A search only returns records where this field has this value.
 *
 * @param field The document ID, the chunk index or a metadata field
 * @param type The type of the field
 * @param value The value: a String, a Long, a Double or a Boolean
 */
public record VectorFilter(String field, VectorFieldType type, Object value) {
  public VectorFilter {
    field = VectorStoreFields.normalizeName(field);
    type = type == null ? VectorFieldType.STRING : type;
  }
}
