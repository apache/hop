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
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorFieldType;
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
import org.apache.hop.vectorstore.util.VectorStoreReturnField;
import org.apache.hop.vectorstore.util.VectorStoreSearchFilter;

/** Looks up the records of a vector store nearest to the embedding of every row. */
@Getter
@Setter
@Transform(
    id = "VectorStoreSearch",
    image = "vector-store.svg",
    name = "i18n::VectorStoreSearch.Name",
    description = "i18n::VectorStoreSearch.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Lookup",
    keywords = "i18n::VectorStoreSearch.Keywords",
    documentationUrl = "/pipeline/transforms/vector-store-search.html")
@GuiPlugin
public class VectorStoreSearchMeta
    extends BaseTransformMeta<VectorStoreSearch, VectorStoreSearchData> {
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "VECTOR_STORE_SEARCH_DIALOG_OPTIONS";
  public static final String WIDGET_EMBEDDING_FIELD = "VECTOR_STORE_SEARCH_EMBEDDING_FIELD";

  private static final String TAB_MAIN = "i18n::VectorStoreSearch.Tab.Main";
  private static final String TAB_MAIN_ORDER = "0100";
  private static final Class<?> PKG = VectorStoreSearchMeta.class;

  @GuiWidgetElement(
      order = "0100",
      type = GuiElementType.METADATA,
      metadata = VectorStoreMeta.class,
      label = "i18n::VectorStoreSearch.connection.Label",
      toolTip = "i18n::VectorStoreSearch.connection.Tooltip",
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
      label = "i18n::VectorStoreSearch.collection.Label",
      toolTip = "i18n::VectorStoreSearch.collection.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "collection")
  private String collection = "hop_rag_chunks";

  @GuiWidgetElement(
      id = WIDGET_EMBEDDING_FIELD,
      order = "0300",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreSearch.embeddingField.Label",
      toolTip = "i18n::VectorStoreSearch.embeddingField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "embeddingField")
  private String embeddingField = "embedding";

  @GuiWidgetElement(
      order = "0400",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::VectorStoreSearch.topK.Label",
      toolTip = "i18n::VectorStoreSearch.topK.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "topK")
  private String topK = "5";

  @GuiWidgetElement(
      order = "0500",
      type = GuiElementType.COMBO,
      label = "i18n::VectorStoreSearch.metric.Label",
      toolTip = "i18n::VectorStoreSearch.metric.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "metric")
  @ExecutionAttribute(key = "hop.vectorstore.search.metric")
  private VectorDistanceMetric metric = VectorDistanceMetric.COSINE;

  @GuiWidgetElement(
      order = "0600",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::VectorStoreSearch.minScore.Label",
      toolTip = "i18n::VectorStoreSearch.minScore.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "minScore")
  private String minScore;

  @GuiWidgetElement(
      order = "0700",
      type = GuiElementType.CHECKBOX,
      label = "i18n::VectorStoreSearch.eatingRowOnNoMatch.Label",
      toolTip = "i18n::VectorStoreSearch.eatingRowOnNoMatch.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "eatingRowOnNoMatch")
  @ExecutionAttribute(key = "hop.vectorstore.search.drop_unmatched")
  private boolean eatingRowOnNoMatch;

  @GuiWidgetElement(
      order = "0800",
      type = GuiElementType.TEXT,
      label = "i18n::VectorStoreSearch.resultIdField.Label",
      toolTip = "i18n::VectorStoreSearch.resultIdField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "resultIdField")
  private String resultIdField = "match_id";

  @GuiWidgetElement(
      order = "0900",
      type = GuiElementType.TEXT,
      label = "i18n::VectorStoreSearch.resultDocumentIdField.Label",
      toolTip = "i18n::VectorStoreSearch.resultDocumentIdField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "resultDocumentIdField")
  private String resultDocumentIdField = "match_document_id";

  @GuiWidgetElement(
      order = "1000",
      type = GuiElementType.TEXT,
      label = "i18n::VectorStoreSearch.resultChunkIndexField.Label",
      toolTip = "i18n::VectorStoreSearch.resultChunkIndexField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "resultChunkIndexField")
  private String resultChunkIndexField = "match_chunk_index";

  @GuiWidgetElement(
      order = "1100",
      type = GuiElementType.TEXT,
      label = "i18n::VectorStoreSearch.resultContentField.Label",
      toolTip = "i18n::VectorStoreSearch.resultContentField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "resultContentField")
  private String resultContentField = "match_content";

  @GuiWidgetElement(
      order = "1200",
      type = GuiElementType.TEXT,
      label = "i18n::VectorStoreSearch.resultScoreField.Label",
      toolTip = "i18n::VectorStoreSearch.resultScoreField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAIN,
      groupOrder = TAB_MAIN_ORDER)
  @HopMetadataProperty(key = "resultScoreField")
  private String resultScoreField = "match_score";

  @HopMetadataProperty(
      key = "filter",
      injectionGroupKey = "FILTERS",
      injectionKeyPrefix = "FILTER_",
      injectionGroupDescription = "VectorStoreSearchMeta.Injection.FILTERS",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.FILTER")
  private List<VectorStoreSearchFilter> filters = new ArrayList<>();

  @HopMetadataProperty(
      key = "return_field",
      injectionGroupKey = "RETURN_FIELDS",
      injectionKeyPrefix = "RETURN_",
      injectionGroupDescription = "VectorStoreSearchMeta.Injection.RETURN_FIELDS",
      injectionKeyDescription = "VectorStoreSearchMeta.Injection.RETURN_FIELD")
  private List<VectorStoreReturnField> returnFields = new ArrayList<>();

  public VectorStoreSearchMeta() {
    filters = new ArrayList<>();
    returnFields = new ArrayList<>();
  }

  @Override
  public Object clone() {
    VectorStoreSearchMeta copy = (VectorStoreSearchMeta) super.clone();
    copy.filters = new ArrayList<>();
    if (filters != null) {
      for (VectorStoreSearchFilter filter : filters) {
        copy.filters.add(new VectorStoreSearchFilter(filter));
      }
    }
    copy.returnFields = new ArrayList<>();
    if (returnFields != null) {
      for (VectorStoreReturnField returnField : returnFields) {
        copy.returnFields.add(new VectorStoreReturnField(returnField));
      }
    }
    return copy;
  }

  @Override
  public void setDefault() {
    connection = "";
    collection = "hop_rag_chunks";
    embeddingField = "embedding";
    topK = "5";
    metric = VectorDistanceMetric.COSINE;
    minScore = null;
    eatingRowOnNoMatch = false;
    resultIdField = "match_id";
    resultDocumentIdField = "match_document_id";
    resultChunkIndexField = "match_chunk_index";
    resultContentField = "match_content";
    resultScoreField = "match_score";
    filters = new ArrayList<>();
    returnFields = new ArrayList<>();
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
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    addField(row, resultIdField, IValueMeta.TYPE_STRING, origin, variables);
    addField(row, resultDocumentIdField, IValueMeta.TYPE_STRING, origin, variables);
    addField(row, resultChunkIndexField, IValueMeta.TYPE_INTEGER, origin, variables);
    addField(row, resultContentField, IValueMeta.TYPE_STRING, origin, variables);
    addField(row, resultScoreField, IValueMeta.TYPE_NUMBER, origin, variables);
    if (returnFields != null) {
      for (VectorStoreReturnField returnField : returnFields) {
        if (returnField == null || Utils.isEmpty(returnField.getFieldName())) {
          continue;
        }
        VectorFieldType type =
            returnField.getType() == null ? VectorFieldType.STRING : returnField.getType();
        addField(row, outputFieldName(returnField), type.getHopType(), origin, variables);
      }
    }
  }

  /** The output field of a returned metadata field: the metadata field's name when empty. */
  public static String outputFieldName(VectorStoreReturnField returnField) {
    return Utils.isEmpty(returnField.getOutputField())
        ? VectorStoreFields.normalizeName(returnField.getFieldName())
        : returnField.getOutputField();
  }

  private static void addField(
      IRowMeta row, String name, int type, String origin, IVariables variables)
      throws HopTransformException {
    String realName = variables.resolve(name);
    if (Utils.isEmpty(realName)) {
      return;
    }
    try {
      IValueMeta valueMeta = ValueMetaFactory.createValueMeta(realName, type);
      valueMeta.setOrigin(origin);
      row.addValueMeta(valueMeta);
    } catch (HopPluginException e) {
      throw new HopTransformException(e);
    }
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
      error(remarks, transformMeta, "VectorStoreSearch.Validation.ConnectionRequired");
    }
    if (Utils.isEmpty(collection)) {
      error(remarks, transformMeta, "VectorStoreSearch.Validation.CollectionRequired");
    }
    if (Utils.isEmpty(embeddingField)) {
      error(remarks, transformMeta, "VectorStoreSearch.Validation.EmbeddingFieldRequired");
    } else if (prev != null && prev.indexOfValue(embeddingField) < 0) {
      error(remarks, transformMeta, "VectorStoreSearch.Validation.FieldNotFound", embeddingField);
    }
    String resolvedTopK = variables.resolve(topK);
    if (!StringUtil.containsVariableToken(resolvedTopK) && Const.toInt(resolvedTopK, -1) <= 0) {
      error(remarks, transformMeta, "VectorStoreSearch.Validation.TopKPositive");
    }
    if (filters != null) {
      for (VectorStoreSearchFilter filter : filters) {
        if (filter == null || Utils.isEmpty(filter.getFieldName())) {
          continue;
        }
        if (!VectorStoreFields.isFilterable(filter.getFieldName())) {
          error(
              remarks,
              transformMeta,
              "VectorStoreSearch.Validation.FilterFieldInvalid",
              filter.getFieldName());
        }
        if (Utils.isEmpty(filter.getStreamField())) {
          error(
              remarks,
              transformMeta,
              "VectorStoreSearch.Validation.FilterStreamFieldRequired",
              filter.getFieldName());
        } else if (prev != null && prev.indexOfValue(filter.getStreamField()) < 0) {
          error(
              remarks,
              transformMeta,
              "VectorStoreSearch.Validation.FieldNotFound",
              filter.getStreamField());
        }
      }
    }
    if (returnFields != null) {
      for (VectorStoreReturnField returnField : returnFields) {
        if (returnField != null
            && !Utils.isEmpty(returnField.getFieldName())
            && (VectorStoreFields.isReserved(returnField.getFieldName())
                || !VectorStoreFields.isValidName(returnField.getFieldName()))) {
          error(
              remarks,
              transformMeta,
              "VectorStoreSearch.Validation.ReturnFieldInvalid",
              returnField.getFieldName());
        }
      }
    }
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
