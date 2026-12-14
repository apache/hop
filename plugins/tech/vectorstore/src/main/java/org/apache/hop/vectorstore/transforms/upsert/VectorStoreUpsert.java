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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorCollectionDefinition;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorMetadataField;
import org.apache.hop.core.vectorstore.VectorRecord;
import org.apache.hop.core.vectorstore.VectorRecordIds;
import org.apache.hop.core.vectorstore.VectorStoreFields;
import org.apache.hop.core.vectorstore.VectorStoreMeta;
import org.apache.hop.core.vectorstore.VectorValues;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.vectorstore.transforms.upsert.VectorStoreUpsertData.MetadataBinding;
import org.apache.hop.vectorstore.transforms.upsert.VectorStoreUpsertData.PendingRow;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;

/**
 * Stores rows as records in a vector store, in batches. A row passes on after the batch it belongs
 * to is written, in the order the rows came in.
 */
public class VectorStoreUpsert extends BaseTransform<VectorStoreUpsertMeta, VectorStoreUpsertData> {
  private static final Class<?> PKG = VectorStoreUpsertMeta.class;

  /** A row that fails before it reaches the vector store, or whose document can't be deleted. */
  static final String CODE_BEFORE_THE_STORE = "VECTORSTOREUPSERT001";

  /** A row whose record the vector store refused. */
  static final String CODE_REFUSED = "VECTORSTOREUPSERT002";

  /**
   * Upper bound on the documents deleted in a run, which are remembered so that each one is deleted
   * once. Forgetting one would delete the records this run already wrote for it.
   */
  static final int MAX_DELETED_DOCUMENTS = 1_000_000;

  public VectorStoreUpsert(
      TransformMeta transformMeta,
      VectorStoreUpsertMeta meta,
      VectorStoreUpsertData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    if (Utils.isEmpty(meta.getConnection())) {
      logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.ConnectionRequired"));
      return false;
    }
    data.collection = resolve(meta.getCollection());
    if (Utils.isEmpty(data.collection)) {
      logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.CollectionRequired"));
      return false;
    }
    data.batchSize = Const.toInt(resolve(meta.getBatchSize()), 100);
    if (data.batchSize <= 0) {
      logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.BatchSizePositive"));
      return false;
    }
    data.dimensions = Const.toInt(resolve(meta.getDimensions()), -1);
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.vectorstore.upsert.create_collection",
            meta.isCreateCollectionIfMissing(),
            "hop.vectorstore.upsert.delete_document_first",
            meta.isDeleteDocumentBeforeUpsert(),
            "hop.vectorstore.upsert.dimensions",
            (long) data.dimensions,
            "hop.vectorstore.upsert.batch_size",
            (long) data.batchSize));

    if (data.dimensions <= 0) {
      logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.DimensionsPositive"));
      return false;
    }
    return super.init();
  }

  /**
   * Creates the collection once for the whole run, before any copy, Spark partition or Beam bundle
   * writes a record, so that they don't race each other creating it.
   */
  @Override
  public void prepareOnce() throws HopException {
    // The engine sets the fields the previous transforms of the real pipeline declare. On Spark and
    // Beam this transform runs in a pipeline of its own on the driver, without those transforms.
    IRowMeta inputFields = getInputRowMeta();
    if (inputFields == null) {
      inputFields = getPipelineMeta().getPrevTransformFields(this, getTransformMeta());
    }
    try (IVectorStoreConnection connection = openConnection()) {
      connection.ensureCollection(collectionDefinition(inputFields));
    }
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      flush();
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      if (meta.isDeleteDocumentBeforeUpsert()) {
        if (isInDistributedPartition(getPipeline())) {
          throw new HopException(
              BaseMessages.getString(PKG, "VectorStoreUpsert.Error.DeleteOnDistributedEngine"));
        }
        if (getTransformMeta().getCopies(this) > 1) {
          throw new HopException(
              BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.DeleteWithMultipleCopies"));
        }
      }
      data.inputRowMeta = getInputRowMeta();
      resolveFieldIndexes();
      data.connection = openConnection();
      if (meta.isCreateCollectionIfMissing() && !isPreparedOnce()) {
        data.connection.ensureCollection(collectionDefinition(data.inputRowMeta));
      }
    }

    PendingRow pending;
    try {
      pending = new PendingRow(row, toRecord(row));
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw e;
      }
      pending = new PendingRow(row, null);
      pending.fail(e.getMessage(), CODE_BEFORE_THE_STORE);
    }

    if (data.pendingRows.isEmpty() && pending.vectorRecord == null) {
      // Nothing waits, and this row has nothing to write: it can go right away.
      releaseRow(pending);
      return true;
    }
    data.pendingRows.add(pending);
    if (pending.vectorRecord != null) {
      data.pendingRecords++;
    }
    // Rows without a record that wait behind one count too: otherwise a long run of them would
    // all wait, without going downstream, until the next record fills the batch.
    if (data.pendingRecords >= data.batchSize || data.pendingRows.size() >= data.batchSize) {
      flush();
    }
    return true;
  }

  /** The single threaded engine ends an iteration here: no row may wait for the next one. */
  @Override
  public void batchComplete() throws HopException {
    flush();
  }

  @Override
  public void dispose() {
    // Only write what waits on a clean end, not after a failure or a stop.
    if (!data.pendingRows.isEmpty() && !isStopped() && getErrors() == 0) {
      try {
        flush();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Error.Writing"), e);
        setErrors(getErrors() + 1);
      }
    }
    data.pendingRows.clear();
    if (data.connection != null) {
      try {
        data.connection.close();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "VectorStoreUpsert.Error.Closing"), e);
      }
      data.connection = null;
    }
    super.dispose();
  }

  IVectorStoreConnection openConnection() throws HopException {
    String connectionName = resolve(meta.getConnection());
    VectorStoreMeta vectorStoreMeta = VectorStoreMeta.load(getMetadataProvider(), connectionName);
    if (vectorStoreMeta == null) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "VectorStoreUpsert.Error.ConnectionNotFound", connectionName));
    }
    return vectorStoreMeta.connect(getLogChannel(), this, getMetadataProvider());
  }

  /** The collection with the metadata fields of the mappings, typed after their stream fields. */
  VectorCollectionDefinition collectionDefinition(IRowMeta inputFields) {
    List<VectorMetadataField> fields = new ArrayList<>();
    if (meta.getFieldMappings() != null) {
      for (VectorStoreFieldMapping mapping : meta.getFieldMappings()) {
        if (mapping == null || Utils.isEmpty(mapping.getFieldName())) {
          continue;
        }
        IValueMeta valueMeta =
            inputFields == null ? null : inputFields.searchValueMeta(mapping.getStreamField());
        fields.add(
            new VectorMetadataField(
                mapping.getFieldName(), VectorFieldType.of(valueMeta), mapping.isIndexed()));
      }
    }
    return new VectorCollectionDefinition(
        data.collection, data.dimensions, meta.getMetric(), fields);
  }

  void resolveFieldIndexes() throws HopException {
    data.contentFieldIndex = requireFieldIndex(meta.getContentField());
    data.embeddingFieldIndex = requireFieldIndex(meta.getEmbeddingField());
    data.idFieldIndex = optionalFieldIndex(meta.getIdField());
    data.documentIdFieldIndex = optionalFieldIndex(meta.getDocumentIdField());
    data.chunkIndexFieldIndex = optionalFieldIndex(meta.getChunkIndexField());
    if (data.idFieldIndex < 0 && data.documentIdFieldIndex < 0) {
      throw new HopException(
          BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.NoIdSource"));
    }
    if (data.idFieldIndex < 0 && data.chunkIndexFieldIndex < 0) {
      // Every chunk of a document would get the ID <document ID>_0 and overwrite the previous one.
      throw new HopException(
          BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.NoChunkIndexSource"));
    }
    data.metadataBindings = new ArrayList<>();
    if (meta.getFieldMappings() == null) {
      return;
    }
    Set<String> names = new LinkedHashSet<>();
    for (VectorStoreFieldMapping mapping : meta.getFieldMappings()) {
      if (mapping == null || Utils.isEmpty(mapping.getFieldName())) {
        continue;
      }
      String name = VectorStoreFields.normalizeName(mapping.getFieldName());
      if (VectorStoreFields.isReserved(name) || !VectorStoreFields.isValidName(name)) {
        throw new HopException(
            BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.MappingInvalidName", name));
      }
      if (!names.add(name)) {
        throw new HopException(
            BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.MappingDuplicate", name));
      }
      int index = requireFieldIndex(mapping.getStreamField());
      IValueMeta valueMeta = data.inputRowMeta.getValueMeta(index);
      data.metadataBindings.add(
          new MetadataBinding(name, index, valueMeta, VectorFieldType.of(valueMeta)));
    }
  }

  private int requireFieldIndex(String fieldName) throws HopException {
    int index = Utils.isEmpty(fieldName) ? -1 : data.inputRowMeta.indexOfValue(fieldName);
    if (index < 0) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "VectorStoreUpsert.Validation.FieldNotFound", String.valueOf(fieldName)));
    }
    return index;
  }

  private int optionalFieldIndex(String fieldName) throws HopException {
    return Utils.isEmpty(fieldName) ? -1 : requireFieldIndex(fieldName);
  }

  /**
   * The record of a row, or null when the row has no content or no embedding: such a row passes on
   * without being stored.
   */
  VectorRecord toRecord(Object[] row) throws HopException {
    String content = getString(row, data.contentFieldIndex);
    // Taken as the raw value: a field of the Vector value type is already a float[].
    @SuppressWarnings("javabugs:S2259") // row comes from getRow(), null-checked in processRow()
    Object embedding = row[data.embeddingFieldIndex];
    if (Utils.isEmpty(content) || VectorValues.isEmpty(embedding)) {
      return null;
    }
    float[] vector;
    try {
      vector = VectorValues.toFloats(embedding);
    } catch (IllegalArgumentException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "VectorStoreUpsert.Error.InvalidEmbedding",
              meta.getEmbeddingField(),
              e.getMessage()));
    }
    if (vector.length != data.dimensions) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "VectorStoreUpsert.Error.WrongDimensions",
              String.valueOf(vector.length),
              String.valueOf(data.dimensions)));
    }
    String documentId = getString(row, data.documentIdFieldIndex);
    Long chunkIndex = chunkIndex(row);
    String id;
    if (data.idFieldIndex >= 0) {
      id = getString(row, data.idFieldIndex);
    } else {
      // A chunk index on its own repeats across documents: the document ID has to be there.
      id = null;
      if (!Utils.isEmpty(documentId)) {
        if (chunkIndex == null) {
          // <document ID>_0 would overwrite the real chunk 0 of the document.
          throw new HopException(
              BaseMessages.getString(PKG, "VectorStoreUpsert.Error.NoChunkIndex"));
        }
        id = VectorRecordIds.of(documentId, chunkIndex);
      }
    }
    if (Utils.isEmpty(id)) {
      throw new HopException(BaseMessages.getString(PKG, "VectorStoreUpsert.Error.NoIdAvailable"));
    }
    Map<String, Object> metadata = new LinkedHashMap<>();
    for (MetadataBinding binding : data.metadataBindings) {
      metadata.put(
          binding.name(),
          binding.type().toStoredValue(binding.valueMeta(), row[binding.streamIndex()]));
    }
    return new VectorRecord(
        id, documentId, chunkIndex == null ? 0L : chunkIndex, content, vector, metadata);
  }

  /** The chunk index of a row: null when there is none. */
  @SuppressWarnings("javabugs:S2259") // index from requireFieldIndex(): the row meta has the field
  private Long chunkIndex(Object[] row) throws HopException {
    if (data.chunkIndexFieldIndex < 0) {
      return null;
    }
    IValueMeta valueMeta = data.inputRowMeta.getValueMeta(data.chunkIndexFieldIndex);
    Object value = row[data.chunkIndexFieldIndex];
    if (valueMeta.isNull(value)) {
      return null;
    }
    if (valueMeta.isNumeric()) {
      return valueMeta.getInteger(value);
    }
    String text = valueMeta.getString(value);
    try {
      return Utils.isEmpty(text) ? null : Long.parseLong(text.trim());
    } catch (NumberFormatException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "VectorStoreUpsert.Error.InvalidChunkIndex", text), e);
    }
  }

  /**
   * True when the transform runs in a per-partition or per-bundle pipeline of a distributed engine
   * (native Spark, Beam), or in a pipeline or workflow started from one (a mapping, an executor).
   * Each partition and bundle has its own instance, and so its own list of deleted documents.
   */
  static boolean isInDistributedPartition(IPipelineEngine<PipelineMeta> pipeline) {
    IPipelineEngine<PipelineMeta> current = pipeline;
    // The depth limits only guard against a loop of parents.
    for (int depth = 0; current != null && depth < 1000; depth++) {
      if (current instanceof Pipeline local && !local.isPreparingTransformsOnce()) {
        return true;
      }
      IPipelineEngine<PipelineMeta> parent = current.getParentPipeline();
      IWorkflowEngine<WorkflowMeta> workflow = current.getParentWorkflow();
      for (int up = 0; parent == null && workflow != null && up < 1000; up++) {
        parent = workflow.getParentPipeline();
        workflow = workflow.getParentWorkflow();
      }
      current = parent;
    }
    return false;
  }

  private String getString(Object[] row, int index) throws HopException {
    return index < 0 ? null : data.inputRowMeta.getString(row, index);
  }

  /**
   * Writes the records of the pending rows, then passes every pending row on in the order the rows
   * came in: a refused one to the error hop, the others to the output.
   */
  void flush() throws HopException {
    if (data.pendingRows.isEmpty()) {
      return;
    }
    List<PendingRow> batch = new ArrayList<>(data.pendingRows);
    data.pendingRows.clear();
    data.pendingRecords = 0;

    if (meta.isDeleteDocumentBeforeUpsert()) {
      deleteDocuments(batch);
    }
    List<PendingRow> toWrite = batch.stream().filter(PendingRow::isToWrite).toList();
    if (!toWrite.isEmpty()) {
      Map<Integer, String> refused = upsert(toWrite);
      for (Map.Entry<Integer, String> entry : refused.entrySet()) {
        toWrite.get(entry.getKey()).fail(entry.getValue(), CODE_REFUSED);
      }
      for (int i = refused.size(); i < toWrite.size(); i++) {
        incrementLinesOutput();
      }
    }
    for (PendingRow pending : batch) {
      releaseRow(pending);
    }
  }

  /**
   * Writes the records. When the batch fails as a whole and there is an error hop, every record is
   * written on its own, to tell the refused ones from the others. Writing a record again only
   * replaces it.
   */
  private Map<Integer, String> upsert(List<PendingRow> toWrite) throws HopException {
    List<VectorRecord> records = toWrite.stream().map(p -> p.vectorRecord).toList();
    boolean errorHandling = getTransformMeta().isDoingErrorHandling();
    Map<Integer, String> refused;
    try {
      refused = data.connection.upsert(data.collection, records);
    } catch (HopException e) {
      if (!errorHandling || records.size() == 1) {
        if (!errorHandling) {
          throw new HopException(BaseMessages.getString(PKG, "VectorStoreUpsert.Error.Writing"), e);
        }
        return Map.of(0, e.getMessage());
      }
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG, "VectorStoreUpsert.Log.RetryingOneByOne", String.valueOf(records.size())));
      }
      refused = new HashMap<>();
      for (int i = 0; i < records.size(); i++) {
        try {
          Map<Integer, String> single =
              data.connection.upsert(data.collection, List.of(records.get(i)));
          if (!single.isEmpty()) {
            refused.put(i, single.values().iterator().next());
          }
        } catch (HopException single) {
          refused.put(i, single.getMessage());
        }
      }
    }
    if (!refused.isEmpty() && !errorHandling) {
      Map.Entry<Integer, String> first = refused.entrySet().iterator().next();
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "VectorStoreUpsert.Error.Refused",
              records.get(first.getKey()).id(),
              first.getValue()));
    }
    return refused;
  }

  /**
   * Deletes the stored records of the documents in the batch that this run did not delete yet. When
   * that fails and there is an error hop, the rows of those documents go there.
   */
  private void deleteDocuments(List<PendingRow> batch) throws HopException {
    Set<String> documentIds = new LinkedHashSet<>();
    for (PendingRow pending : batch) {
      if (pending.isToWrite()) {
        String documentId = pending.vectorRecord.documentId();
        if (!Utils.isEmpty(documentId) && !data.deletedDocuments.contains(documentId)) {
          documentIds.add(documentId);
        }
      }
    }
    if (documentIds.isEmpty()) {
      return;
    }
    try {
      if (data.deletedDocuments.size() + documentIds.size() > MAX_DELETED_DOCUMENTS) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "VectorStoreUpsert.Error.TooManyDeletedDocuments",
                String.valueOf(MAX_DELETED_DOCUMENTS)));
      }
      data.connection.deleteDocuments(data.collection, new ArrayList<>(documentIds));
      data.deletedDocuments.addAll(documentIds);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw new HopException(
            BaseMessages.getString(PKG, "VectorStoreUpsert.Error.Deleting", documentIds.toString()),
            e);
      }
      for (PendingRow pending : batch) {
        if (pending.isToWrite() && documentIds.contains(pending.vectorRecord.documentId())) {
          pending.fail(e.getMessage(), CODE_BEFORE_THE_STORE);
        }
      }
    }
  }

  private void releaseRow(PendingRow pending) throws HopException {
    if (pending.isFailed()) {
      putError(data.inputRowMeta, pending.row, 1L, pending.errorMessage, null, pending.errorCode);
    } else {
      putRow(data.inputRowMeta, pending.row);
    }
  }
}
