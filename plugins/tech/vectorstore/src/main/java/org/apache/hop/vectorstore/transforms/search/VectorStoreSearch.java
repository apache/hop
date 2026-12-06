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

package org.apache.hop.vectorstore.transforms.search;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.vectorstore.VectorFilter;
import org.apache.hop.core.vectorstore.VectorMetadataField;
import org.apache.hop.core.vectorstore.VectorSearchHit;
import org.apache.hop.core.vectorstore.VectorSearchRequest;
import org.apache.hop.core.vectorstore.VectorStoreFields;
import org.apache.hop.core.vectorstore.VectorStoreMeta;
import org.apache.hop.core.vectorstore.VectorValues;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.vectorstore.transforms.search.VectorStoreSearchData.FilterBinding;
import org.apache.hop.vectorstore.util.VectorStoreReturnField;
import org.apache.hop.vectorstore.util.VectorStoreSearchFilter;

/** Looks up the records nearest to the embedding of every row, a row per record found. */
public class VectorStoreSearch extends BaseTransform<VectorStoreSearchMeta, VectorStoreSearchData> {
  private static final Class<?> PKG = VectorStoreSearchMeta.class;

  static final String CODE_SEARCH_FAILED = "VECTORSTORESEARCH001";

  public VectorStoreSearch(
      TransformMeta transformMeta,
      VectorStoreSearchMeta meta,
      VectorStoreSearchData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    if (Utils.isEmpty(meta.getConnection())) {
      logError(BaseMessages.getString(PKG, "VectorStoreSearch.Validation.ConnectionRequired"));
      return false;
    }
    data.collection = resolve(meta.getCollection());
    if (Utils.isEmpty(data.collection)) {
      logError(BaseMessages.getString(PKG, "VectorStoreSearch.Validation.CollectionRequired"));
      return false;
    }
    data.topK = Const.toInt(resolve(meta.getTopK()), -1);
    if (data.topK <= 0) {
      logError(BaseMessages.getString(PKG, "VectorStoreSearch.Validation.TopKPositive"));
      return false;
    }
    String minScore = resolve(meta.getMinScore());
    if (Utils.isEmpty(minScore)) {
      data.minScore = null;
    } else {
      try {
        data.minScore = Double.parseDouble(minScore.trim());
      } catch (NumberFormatException e) {
        logError(
            BaseMessages.getString(PKG, "VectorStoreSearch.Validation.MinScoreNumber", minScore));
        return false;
      }
    }
    final var attributes = new LinkedHashMap<String, Object>();
    attributes.put("hop.vectorstore.search.top_k", (long) data.topK);
    if (data.minScore != null && Double.isFinite(data.minScore)) {
      attributes.put("hop.vectorstore.search.min_score", data.minScore);
    }
    ExecutionAttributes.merge(this, attributes);
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      data.inputRowMeta = getInputRowMeta();
      data.outputRowMeta = data.inputRowMeta.clone();
      meta.getFields(
          data.outputRowMeta, getTransformName(), null, null, this, getMetadataProvider());
      resolveFields();
      data.connection = openConnection();
    }

    try {
      search(row);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw e;
      }
      putError(
          data.inputRowMeta, row, 1, e.getMessage(), meta.getEmbeddingField(), CODE_SEARCH_FAILED);
    }
    return true;
  }

  private void search(Object[] row) throws HopException {
    // Taken as the raw value: a field of the Vector value type is already a float[].
    Object embedding = row[data.embeddingFieldIndex];
    if (VectorValues.isEmpty(embedding)) {
      // No query vector: handled like a search without matches, not as a failure.
      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(
                PKG, "VectorStoreSearch.Log.EmptyEmbedding", meta.getEmbeddingField()));
      }
      handleNoMatch(row);
      return;
    }
    float[] vector;
    try {
      vector = VectorValues.toFloats(embedding);
    } catch (IllegalArgumentException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "VectorStoreSearch.Error.InvalidEmbedding",
              meta.getEmbeddingField(),
              e.getMessage()));
    }

    List<VectorFilter> filters = filters(row);
    if (filters.stream().anyMatch(filter -> filter.value() == null)) {
      // An empty value matches nothing, the same on every store.
      handleNoMatch(row);
      return;
    }
    VectorSearchRequest request =
        new VectorSearchRequest(
            data.collection, vector, data.topK, meta.getMetric(), filters, data.returnFields);
    List<VectorSearchHit> hits;
    try {
      hits = data.connection.search(request);
    } catch (HopException e) {
      throw new HopException(BaseMessages.getString(PKG, "VectorStoreSearch.Error.Searching"), e);
    }

    // All the match rows first: when a later hit can't be converted, the input row goes to the
    // error hop without any of its matches having gone to the output.
    List<Object[]> outputRows = new ArrayList<>();
    for (VectorSearchHit hit : hits) {
      // After the top k: a search can return fewer than k rows. The same on every store.
      if (data.minScore != null && hit.score() < data.minScore) {
        continue;
      }
      Object[] outputRow = RowDataUtil.createResizedCopy(row, data.outputRowMeta.size());
      setField(outputRow, data.resultIdFieldIndex, hit.id());
      setField(outputRow, data.resultDocumentIdFieldIndex, hit.documentId());
      setField(outputRow, data.resultChunkIndexFieldIndex, hit.chunkIndex());
      setField(outputRow, data.resultContentFieldIndex, hit.content());
      setField(outputRow, data.resultScoreFieldIndex, hit.score());
      for (int i = 0; i < data.returnFields.size(); i++) {
        VectorMetadataField field = data.returnFields.get(i);
        setField(
            outputRow,
            data.returnFieldIndexes.get(i),
            field.type().fromStoredValue(hit.metadata().get(field.name())));
      }
      outputRows.add(outputRow);
    }
    if (outputRows.isEmpty()) {
      handleNoMatch(row);
    }
    for (Object[] outputRow : outputRows) {
      putRow(data.outputRowMeta, outputRow);
    }
  }

  /** The filters of a row. A filter set to skip an empty value is left out when it is empty. */
  private List<VectorFilter> filters(Object[] row) throws HopException {
    List<VectorFilter> filters = new ArrayList<>();
    for (FilterBinding binding : data.filterBindings) {
      Object value = binding.type().toStoredValue(binding.valueMeta(), row[binding.streamIndex()]);
      if (binding.skipIfEmpty() && (value == null || value.toString().isEmpty())) {
        if (isRowLevel()) {
          logRowlevel(
              BaseMessages.getString(
                  PKG, "VectorStoreSearch.Log.SkippedEmptyFilter", binding.field()));
        }
        continue;
      }
      filters.add(new VectorFilter(binding.field(), binding.type(), value));
    }
    return filters;
  }

  /** The input row with empty match fields, unless rows without a match are dropped. */
  private void handleNoMatch(Object[] row) throws HopException {
    if (meta.isEatingRowOnNoMatch()) {
      return;
    }
    putRow(data.outputRowMeta, RowDataUtil.createResizedCopy(row, data.outputRowMeta.size()));
  }

  void resolveFields() throws HopException {
    data.embeddingFieldIndex = data.inputRowMeta.indexOfValue(meta.getEmbeddingField());
    if (data.embeddingFieldIndex < 0) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "VectorStoreSearch.Validation.FieldNotFound", meta.getEmbeddingField()));
    }
    // The fields getFields() appends, by position: a field with the name of an input field is
    // renamed there (category_1), so a lookup by name would find the input field.
    int[] nextOutputIndex = {data.inputRowMeta.size()};
    data.resultIdFieldIndex = outputIndex(meta.getResultIdField(), nextOutputIndex);
    data.resultDocumentIdFieldIndex = outputIndex(meta.getResultDocumentIdField(), nextOutputIndex);
    data.resultChunkIndexFieldIndex = outputIndex(meta.getResultChunkIndexField(), nextOutputIndex);
    data.resultContentFieldIndex = outputIndex(meta.getResultContentField(), nextOutputIndex);
    data.resultScoreFieldIndex = outputIndex(meta.getResultScoreField(), nextOutputIndex);

    data.filterBindings = new ArrayList<>();
    if (meta.getFilters() != null) {
      for (VectorStoreSearchFilter filter : meta.getFilters()) {
        if (filter == null || Utils.isEmpty(filter.getFieldName())) {
          continue;
        }
        String field = VectorStoreFields.normalizeName(filter.getFieldName());
        if (!VectorStoreFields.isFilterable(field)) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "VectorStoreSearch.Validation.FilterFieldInvalid", field));
        }
        int index = data.inputRowMeta.indexOfValue(filter.getStreamField());
        if (index < 0) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "VectorStoreSearch.Validation.FieldNotFound", filter.getStreamField()));
        }
        IValueMeta valueMeta = data.inputRowMeta.getValueMeta(index);
        data.filterBindings.add(
            new FilterBinding(
                field,
                index,
                valueMeta,
                filterType(field, filter.getType(), valueMeta),
                filter.isSkipIfEmpty()));
      }
    }

    data.returnFields = new ArrayList<>();
    data.returnFieldIndexes = new ArrayList<>();
    if (meta.getReturnFields() != null) {
      for (VectorStoreReturnField returnField : meta.getReturnFields()) {
        if (returnField == null || Utils.isEmpty(returnField.getFieldName())) {
          continue;
        }
        VectorMetadataField field =
            new VectorMetadataField(returnField.getFieldName(), returnField.getType(), false);
        if (VectorStoreFields.isReserved(field.name())
            || !VectorStoreFields.isValidName(field.name())) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "VectorStoreSearch.Validation.ReturnFieldInvalid", field.name()));
        }
        data.returnFields.add(field);
        data.returnFieldIndexes.add(
            outputIndex(VectorStoreSearchMeta.outputFieldName(returnField), nextOutputIndex));
      }
    }
    if (nextOutputIndex[0] != data.outputRowMeta.size()) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "VectorStoreSearch.Error.OutputFieldsMismatch",
              String.valueOf(nextOutputIndex[0]),
              String.valueOf(data.outputRowMeta.size())));
    }
  }

  /**
   * The type the stream value is converted to. The document ID is text and the chunk index a number
   * on every store. A metadata field has the type of the filter, which has to be the type the field
   * was stored with; the type of the stream field when it has none.
   */
  private static VectorFieldType filterType(
      String field, VectorFieldType type, IValueMeta valueMeta) {
    return switch (field) {
      case VectorStoreFields.DOCUMENT_ID -> VectorFieldType.STRING;
      case VectorStoreFields.CHUNK_INDEX -> VectorFieldType.INTEGER;
      default -> type != null ? type : VectorFieldType.of(valueMeta);
    };
  }

  /**
   * The index of an output field that getFields() appends, in the same order and skipping the same
   * empty names. Moves the next index on when the field is there.
   */
  private int outputIndex(String fieldName, int[] nextOutputIndex) {
    if (Utils.isEmpty(resolve(fieldName))) {
      return -1;
    }
    return nextOutputIndex[0]++;
  }

  private IVectorStoreConnection openConnection() throws HopException {
    String connectionName = resolve(meta.getConnection());
    VectorStoreMeta vectorStoreMeta = VectorStoreMeta.load(getMetadataProvider(), connectionName);
    if (vectorStoreMeta == null) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "VectorStoreSearch.Error.ConnectionNotFound", connectionName));
    }
    return vectorStoreMeta.connect(getLogChannel(), this, getMetadataProvider());
  }

  private static void setField(Object[] row, int index, Object value) {
    if (index >= 0 && index < row.length) {
      row[index] = value;
    }
  }

  @Override
  public void dispose() {
    if (data.connection != null) {
      try {
        data.connection.close();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "VectorStoreSearch.Error.Closing"), e);
      }
      data.connection = null;
    }
    super.dispose();
  }
}
