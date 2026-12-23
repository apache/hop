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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One record to store: usually a chunk of a document with its embedding.
 *
 * @param id The ID, unique in the collection. Stores that only accept UUIDs store {@link
 *     VectorRecordIds#toUuid(String)} as their own ID and keep this one in {@link
 *     VectorStoreFields#RECORD_ID}.
 * @param documentId The document the chunk belongs to, may be null
 * @param chunkIndex The position of the chunk in the document
 * @param content The text of the chunk
 * @param vector The embedding
 * @param metadata The metadata values by field name: a String, a Long, a Double, a Boolean or null
 */
@SuppressWarnings("java:S6218") // a value holder, never compared or hashed
public record VectorRecord(
    String id,
    String documentId,
    long chunkIndex,
    String content,
    float[] vector,
    Map<String, Object> metadata) {
  public VectorRecord {
    metadata =
        metadata == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
  }
}
