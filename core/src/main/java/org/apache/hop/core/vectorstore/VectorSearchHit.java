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
 * A record found by a search.
 *
 * @param id The ID of the record as it was stored, see {@link VectorRecord#id()}
 * @param documentId The document ID
 * @param chunkIndex The chunk index, null when the store has none
 * @param content The text
 * @param score How near the record is to the query vector, see {@link VectorDistanceMetric}
 * @param metadata The requested metadata fields by name: a String, a Long, a Double, a Boolean or
 *     null
 */
public record VectorSearchHit(
    String id,
    String documentId,
    Long chunkIndex,
    String content,
    double score,
    Map<String, Object> metadata) {
  public VectorSearchHit {
    metadata =
        metadata == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(metadata));
  }
}
