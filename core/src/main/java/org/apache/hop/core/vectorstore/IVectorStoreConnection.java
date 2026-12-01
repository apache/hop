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
import java.util.Map;
import org.apache.hop.core.exception.HopException;

/**
 * An open connection to a vector store. Every vector store type stores the same records: an ID, a
 * document ID, a chunk index, the content, the vector and metadata fields, in a collection with a
 * fixed number of dimensions and a distance metric. See {@link VectorStoreFields} for the names.
 */
public interface IVectorStoreConnection extends AutoCloseable {

  /**
   * Create the collection when it does not exist, and add the metadata fields it is missing. Fails
   * when the collection exists with another distance metric or number of dimensions, when the
   * vector store can tell.
   */
  void ensureCollection(VectorCollectionDefinition definition) throws HopException;

  /**
   * Insert the records, or replace the records with the same ID.
   *
   * @return The records the vector store refused, by their index in {@code records}, with the
   *     reason. Empty when all records were written.
   * @throws HopException when the batch failed as a whole, without telling which records caused it.
   *     None of the records may have been written then.
   */
  Map<Integer, String> upsert(String collection, List<VectorRecord> records) throws HopException;

  /** Delete every record of these documents. */
  void deleteDocuments(String collection, List<String> documentIds) throws HopException;

  /**
   * The records nearest to the query vector, the nearest first, at most {@link
   * VectorSearchRequest#topK()} of them. The scores follow {@link VectorDistanceMetric}: higher is
   * nearer, the same on every vector store type.
   */
  List<VectorSearchHit> search(VectorSearchRequest request) throws HopException;

  @Override
  void close() throws HopException;
}
