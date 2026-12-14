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
import java.util.function.IntPredicate;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorStoreFields;
import org.apache.hop.core.vectorstore.VectorStoreMeta;
import org.apache.hop.execution.context.ExecutionAttribute;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;

/** Stores rows with an embedding as records in a vector store collection. */
@Getter
@Setter
@Transform(
    id = "VectorStoreUpsert",
    image = "vector-store.svg",
    name = "i18n::VectorStoreUpsert.Name",
    description = "i18n::VectorStoreUpsert.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Output",
    keywords = "i18n::VectorStoreUpsert.Keywords",
    documentationUrl = "/pipeline/transforms/vector-store-upsert.html")
@GuiPlugin
public class VectorStoreUpsertMeta
    extends BaseTransformMeta<VectorStoreUpsert, VectorStoreUpsertData> {
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "VECTOR_STORE_UPSERT_DIALOG_OPTIONS";
  public static final String WIDGET_ID_FIELD = "VECTOR_STORE_UPSERT_ID_FIELD";
  public static final String WIDGET_DOCUMENT_ID_FIELD = "VECTOR_STORE_UPSERT_DOCUMENT_ID_FIELD";
  public static final String WIDGET_CHUNK_INDEX_FIELD = "VECTOR_STORE_UPSERT_CHUNK_INDEX_FIELD";
  public static final String WIDGET_CONTENT_FIELD = "VECTOR_STORE_UPSERT_CONTENT_FIELD";
  public static final String WIDGET_EMBEDDING_FIELD = "VECTOR_STORE_UPSERT_EMBEDDING_FIELD";

  private static final String TAB_MAIN = "i18n::VectorStoreUpsert.Tab.Main";
  private static final String TAB_MAIN_ORDER = "0100";
  private static final Class<?> PKG = VectorStoreUpsertMeta.class;

  @GuiWidgetElement(
      order = "0100",
      type = GuiElementType.METADATA,
      metadata = VectorStoreMeta.class,
      label = "i18n::VectorStoreUpsert.connection.Label",
      toolTip = "i18n::VectorStoreUpsert.connection.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(
      key = "connection",
      hopMetadataPropertyType = HopMetadataPropertyType.VECTOR_STORE_CONNECTION)
  private String connection;

  @GuiWidgetElement(
      order = "0200",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::VectorStoreUpsert.collection.Label",
      toolTip = "i18n::VectorStoreUpsert.collection.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "collection")
  private String collection = "hop_rag_chunks";

  @GuiWidgetElement(
      id = WIDGET_ID_FIELD,
      order = "0300",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.idField.Label",
      toolTip = "i18n::VectorStoreUpsert.idField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "idField")
  private String idField;

  @GuiWidgetElement(
      id = WIDGET_DOCUMENT_ID_FIELD,
      order = "0400",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.documentIdField.Label",
      toolTip = "i18n::VectorStoreUpsert.documentIdField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "documentIdField")
  private String documentIdField = "document_id";

  @GuiWidgetElement(
      id = WIDGET_CHUNK_INDEX_FIELD,
      order = "0500",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.chunkIndexField.Label",
      toolTip = "i18n::VectorStoreUpsert.chunkIndexField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "chunkIndexField")
  private String chunkIndexField = "chunk_index";

  @GuiWidgetElement(
      id = WIDGET_CONTENT_FIELD,
      order = "0600",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.contentField.Label",
      toolTip = "i18n::VectorStoreUpsert.contentField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "contentField")
  private String contentField = "chunk_text";

  @GuiWidgetElement(
      id = WIDGET_EMBEDDING_FIELD,
      order = "0700",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.embeddingField.Label",
      toolTip = "i18n::VectorStoreUpsert.embeddingField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "embeddingField")
  private String embeddingField = "embedding";

  @GuiWidgetElement(
      order = "0800",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::VectorStoreUpsert.dimensions.Label",
      toolTip = "i18n::VectorStoreUpsert.dimensions.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "dimensions")
  private String dimensions = "768";

  @GuiWidgetElement(
      order = "0900",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreUpsert.metric.Label",
      toolTip = "i18n::VectorStoreUpsert.metric.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "metric")
  @ExecutionAttribute(key = "hop.vectorstore.upsert.metric")
  private VectorDistanceMetric metric = VectorDistanceMetric.COSINE;

  @GuiWidgetElement(
      order = "1000",
      type = GuiElementType.CHECKBOX,
      label = "i18n::VectorStoreUpsert.createCollectionIfMissing.Label",
      toolTip = "i18n::VectorStoreUpsert.createCollectionIfMissing.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "createCollectionIfMissing")
  @ExecutionAttribute(key = "hop.vectorstore.upsert.create_collection")
  private boolean createCollectionIfMissing = true;

  @GuiWidgetElement(
      order = "1100",
      type = GuiElementType.CHECKBOX,
      label = "i18n::VectorStoreUpsert.deleteDocumentBeforeUpsert.Label",
      toolTip = "i18n::VectorStoreUpsert.deleteDocumentBeforeUpsert.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "deleteDocumentBeforeUpsert")
  @ExecutionAttribute(key = "hop.vectorstore.upsert.delete_document_first")
  private boolean deleteDocumentBeforeUpsert = false;

  @GuiWidgetElement(
      order = "1200",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::VectorStoreUpsert.batchSize.Label",
      toolTip = "i18n::VectorStoreUpsert.batchSize.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "batchSize")
  private String batchSize = "100";

  @HopMetadataProperty(
      key = "mapping",
      injectionGroupKey = "MAPPINGS",
      injectionGroupDescription = "VectorStoreUpsertMeta.Injection.MAPPINGS",
      injectionKeyDescription = "VectorStoreUpsertMeta.Injection.MAPPING")
  private List<VectorStoreFieldMapping> fieldMappings = new ArrayList<>();

  public VectorStoreUpsertMeta() {
    fieldMappings = new ArrayList<>();
  }

  @Override
  public Object clone() {
    VectorStoreUpsertMeta copy = (VectorStoreUpsertMeta) super.clone();
    copy.fieldMappings = new ArrayList<>();
    if (fieldMappings != null) {
      for (VectorStoreFieldMapping mapping : fieldMappings) {
        copy.fieldMappings.add(new VectorStoreFieldMapping(mapping));
      }
    }
    return copy;
  }

  @Override
  public void setDefault() {
    connection = "";
    collection = "hop_rag_chunks";
    idField = null;
    documentIdField = "document_id";
    chunkIndexField = "chunk_index";
    contentField = "chunk_text";
    embeddingField = "embedding";
    dimensions = "768";
    metric = VectorDistanceMetric.COSINE;
    createCollectionIfMissing = true;
    deleteDocumentBeforeUpsert = false;
    batchSize = "100";
    fieldMappings = new ArrayList<>();
  }

  /** The collection is created once per run, not by every copy or partition. */
  @Override
  public boolean needsPrepareOnce(IVariables variables) {
    return createCollectionIfMissing && !Utils.isEmpty(connection);
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }

  @Override
  public void getFields(
      IRowMeta row,
      String origin,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    // The input rows pass through unchanged.
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    if (Utils.isEmpty(connection)) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.ConnectionRequired");
    }
    if (Utils.isEmpty(collection)) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.CollectionRequired");
    }
    checkField(remarks, transformMeta, prev, contentField, "ContentField", true);
    checkField(remarks, transformMeta, prev, embeddingField, "EmbeddingField", true);
    if (Utils.isEmpty(idField)) {
      if (Utils.isEmpty(documentIdField)) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation.NoIdSource");
      }
      if (Utils.isEmpty(chunkIndexField)) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation.NoChunkIndexSource");
      }
    } else {
      checkField(remarks, transformMeta, prev, idField, "IdField", false);
    }
    checkField(remarks, transformMeta, prev, documentIdField, "DocumentIdField", false);
    checkField(remarks, transformMeta, prev, chunkIndexField, "ChunkIndexField", false);
    // Both take variables, which a design-time check can't always resolve.
    if (isResolvedNumberBad(variables, dimensions, value -> value <= 0)) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.DimensionsPositive");
    }
    if (isResolvedNumberBad(variables, batchSize, value -> value <= 0)) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.BatchSizePositive");
    }
    checkMappings(remarks, transformMeta, prev);
    // Every copy keeps its own list of deleted documents, so a second copy could delete the
    // records the first one just wrote for the same document.
    if (deleteDocumentBeforeUpsert
        && transformMeta != null
        && transformMeta.getCopies(variables) > 1) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.DeleteWithMultipleCopies");
    }
    // Every Spark partition and Beam bundle runs its own instance with its own list as well: the
    // transform refuses the option there at runtime.
    if (deleteDocumentBeforeUpsert) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_COMMENT,
              BaseMessages.getString(PKG, "VectorStoreUpsert.Validation.DeleteOnLocalEngineOnly"),
              transformMeta));
    }
  }

  private void checkMappings(
      List<ICheckResult> remarks, TransformMeta transformMeta, IRowMeta prev) {
    if (fieldMappings == null) {
      return;
    }
    Set<String> names = new HashSet<>();
    for (VectorStoreFieldMapping mapping : fieldMappings) {
      if (mapping == null || Utils.isEmpty(mapping.getFieldName())) {
        continue;
      }
      String name = VectorStoreFields.normalizeName(mapping.getFieldName());
      if (VectorStoreFields.isReserved(name)) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation.MappingReserved", name);
      } else if (!VectorStoreFields.isValidName(name)) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation.MappingInvalidName", name);
      } else if (!names.add(name)) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation.MappingDuplicate", name);
      }
      if (Utils.isEmpty(mapping.getStreamField())) {
        error(
            remarks,
            transformMeta,
            "VectorStoreUpsert.Validation.MappingStreamFieldRequired",
            name);
      } else if (prev != null && prev.indexOfValue(mapping.getStreamField()) < 0) {
        error(
            remarks,
            transformMeta,
            "VectorStoreUpsert.Validation.FieldNotFound",
            mapping.getStreamField());
      }
    }
  }

  private static void checkField(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      IRowMeta prev,
      String field,
      String what,
      boolean required) {
    if (Utils.isEmpty(field)) {
      if (required) {
        error(remarks, transformMeta, "VectorStoreUpsert.Validation." + what + "Required");
      }
    } else if (prev != null && prev.indexOfValue(field) < 0) {
      error(remarks, transformMeta, "VectorStoreUpsert.Validation.FieldNotFound", field);
    }
  }

  /**
   * True when {@code value} resolves to a fixed number that {@code invalid} rejects. A value that
   * still holds a variable after substitution can't be judged at design time and passes.
   */
  private static boolean isResolvedNumberBad(
      IVariables variables, String value, IntPredicate invalid) {
    String resolved = variables.resolve(value);
    if (StringUtil.containsVariableToken(resolved)) {
      return false;
    }
    return invalid.test(Const.toInt(resolved, -1));
  }

  private static void error(
      List<ICheckResult> remarks, TransformMeta transformMeta, String key, String... parameters) {
    remarks.add(
        new CheckResult(
            ICheckResult.TYPE_RESULT_ERROR,
            BaseMessages.getString(PKG, key, parameters),
            transformMeta));
  }
}
