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
 * A collection of records with vectors: a table, a collection or a class, depending on the store.
 *
 * @param name The name of the collection
 * @param dimensions The number of dimensions of the vectors
 * @param metric How the vectors are compared, cosine when null
 * @param metadataFields The metadata fields, next to the fields every record has
 */
public record VectorCollectionDefinition(
    String name,
    int dimensions,
    VectorDistanceMetric metric,
    List<VectorMetadataField> metadataFields) {
  public VectorCollectionDefinition {
    metric = metric == null ? VectorDistanceMetric.COSINE : metric;
    metadataFields = metadataFields == null ? List.of() : List.copyOf(metadataFields);
  }
}
