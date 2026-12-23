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

import java.util.List;

/**
 * A search for the records nearest to a vector.
 *
 * @param collection The collection to search
 * @param vector The query vector
 * @param topK The maximum number of records to return
 * @param metric The metric the scores are computed with. Stores that fix the metric when the
 *     collection is created fail when it is another one.
 * @param filters Every filter has to match, none when empty
 * @param returnFields The metadata fields to return with every hit
 */
@SuppressWarnings("java:S6218") // a value holder, never compared or hashed
public record VectorSearchRequest(
    String collection,
    float[] vector,
    int topK,
    VectorDistanceMetric metric,
    List<VectorFilter> filters,
    List<VectorMetadataField> returnFields) {
  public VectorSearchRequest {
    metric = metric == null ? VectorDistanceMetric.COSINE : metric;
    filters = filters == null ? List.of() : List.copyOf(filters);
    returnFields = returnFields == null ? List.of() : List.copyOf(returnFields);
  }
}
