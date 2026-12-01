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

package org.apache.hop.vectorstore.transforms.upsert;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;

public class VectorStoreUpsertData extends BaseTransformData implements ITransformData {
  public IRowMeta inputRowMeta;
  public IVectorStoreConnection connection;
  public String collection;
  public int batchSize;
  public int dimensions;

  public int idFieldIndex = -1;
  public int documentIdFieldIndex = -1;
  public int chunkIndexFieldIndex = -1;
  public int contentFieldIndex = -1;
  public int embeddingFieldIndex = -1;
  public List<MetadataBinding> metadataBindings = new ArrayList<>();

  /** The rows of the current batch, in the order they came in. */
  public List<PendingRow> pendingRows = new ArrayList<>();

  /** The number of pending rows with a record to write. */
  public int pendingRecords;

  /** The documents deleted in this run, so that each one is deleted once. */
  public Set<String> deletedDocuments = new HashSet<>();

  /** A metadata field and the stream field it comes from. */
  public record MetadataBinding(
      String name, int streamIndex, IValueMeta valueMeta, VectorFieldType type) {}

  /** A row waiting for the batch it belongs to. */
  public static class PendingRow {
    public final Object[] row;
    public final VectorRecord vectorRecord;
    public String errorMessage;
    public String errorCode;

    public PendingRow(Object[] row, VectorRecord vectorRecord) {
      this.row = row;
      this.vectorRecord = vectorRecord;
    }

    public void fail(String message, String code) {
      this.errorMessage = message;
      this.errorCode = code;
    }

    public boolean isFailed() {
      return errorCode != null;
    }

    /** True for a row with a record to write that did not fail yet. */
    public boolean isToWrite() {
      return vectorRecord != null && !isFailed();
    }
  }
}
