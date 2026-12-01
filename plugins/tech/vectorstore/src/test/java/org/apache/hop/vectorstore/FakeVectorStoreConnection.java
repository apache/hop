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

package org.apache.hop.vectorstore;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;

/** A vector store in memory, which records the calls and can refuse records. */
public class FakeVectorStoreConnection implements IVectorStoreConnection {
  public final Map<String, VectorRecord> records = new LinkedHashMap<>();
  public final List<String> calls = new ArrayList<>();
  public final List<VectorCollectionDefinition> definitions = new ArrayList<>();
  public final List<VectorSearchRequest> searches = new ArrayList<>();

  /** Records with these IDs are refused. */
  public final Set<String> refusedIds = new HashSet<>();

  /** True: a batch with a refused record fails as a whole, like Qdrant. False: like Weaviate. */
  public boolean failingWholeBatch;

  public boolean failingDeletes;

  public List<VectorSearchHit> hits = new ArrayList<>();
  public boolean closed;

  @Override
  public void ensureCollection(VectorCollectionDefinition definition) {
    calls.add("ensure " + definition.name());
    definitions.add(definition);
  }

  @Override
  public Map<Integer, String> upsert(String collection, List<VectorRecord> batch)
      throws HopException {
    List<String> ids = batch.stream().map(VectorRecord::id).toList();
    calls.add("upsert " + ids);
    Map<Integer, String> refused = new LinkedHashMap<>();
    for (int i = 0; i < batch.size(); i++) {
      if (refusedIds.contains(batch.get(i).id())) {
        if (failingWholeBatch) {
          throw new HopException("batch refused because of " + batch.get(i).id());
        }
        refused.put(i, "refused " + batch.get(i).id());
      }
    }
    for (int i = 0; i < batch.size(); i++) {
      if (!refused.containsKey(i)) {
        records.put(batch.get(i).id(), batch.get(i));
      }
    }
    return refused;
  }

  @Override
  public void deleteDocuments(String collection, List<String> documentIds) throws HopException {
    calls.add("delete " + documentIds);
    if (failingDeletes) {
      throw new HopException("delete refused");
    }
    records.values().removeIf(r -> documentIds.contains(r.documentId()));
  }

  @Override
  public List<VectorSearchHit> search(VectorSearchRequest request) {
    searches.add(request);
    return hits;
  }

  @Override
  public void close() {
    closed = true;
  }
}
