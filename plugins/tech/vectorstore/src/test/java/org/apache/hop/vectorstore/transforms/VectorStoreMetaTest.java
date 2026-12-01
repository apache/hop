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

package org.apache.hop.vectorstore.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vectorstore.VectorDistanceMetric;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.vectorstore.transforms.search.VectorStoreSearchMeta;
import org.apache.hop.vectorstore.transforms.upsert.VectorStoreUpsertMeta;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;
import org.apache.hop.vectorstore.util.VectorStoreReturnField;
import org.apache.hop.vectorstore.util.VectorStoreSearchFilter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;

class VectorStoreMetaTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static <T> T roundTrip(T original, Class<T> clazz) throws Exception {
    String xml = "<transform>" + XmlMetadataUtil.serializeObjectToXml(original) + "</transform>";
    Document document = XmlHandler.loadXmlString(xml);
    return XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.getSubNode(document, "transform"), clazz, null);
  }

  @Test
  void testUpsertRoundTrip() throws Exception {
    VectorStoreUpsertMeta original = new VectorStoreUpsertMeta();
    original.setDefault();
    original.setConnection("qdrant");
    original.setCollection("docs");
    original.setIdField("id");
    original.setDimensions("${DIMENSIONS}");
    original.setMetric(VectorDistanceMetric.INNER_PRODUCT);
    original.setCreateCollectionIfMissing(false);
    original.setDeleteDocumentBeforeUpsert(true);
    original.setBatchSize("50");
    original.setFieldMappings(
        List.of(
            new VectorStoreFieldMapping("source", "url", true),
            new VectorStoreFieldMapping("year", "year", false)));

    VectorStoreUpsertMeta copy = roundTrip(original, VectorStoreUpsertMeta.class);
    assertEquals("qdrant", copy.getConnection());
    assertEquals("docs", copy.getCollection());
    assertEquals("id", copy.getIdField());
    assertEquals("${DIMENSIONS}", copy.getDimensions());
    assertEquals(VectorDistanceMetric.INNER_PRODUCT, copy.getMetric());
    assertFalse(copy.isCreateCollectionIfMissing());
    assertTrue(copy.isDeleteDocumentBeforeUpsert());
    assertEquals("50", copy.getBatchSize());
    assertEquals(2, copy.getFieldMappings().size());
    assertEquals("source", copy.getFieldMappings().get(0).getFieldName());
    assertEquals("url", copy.getFieldMappings().get(0).getStreamField());
    assertTrue(copy.getFieldMappings().get(0).isIndexed());
    assertFalse(copy.getFieldMappings().get(1).isIndexed());

    VectorStoreUpsertMeta clone = (VectorStoreUpsertMeta) original.clone();
    assertEquals(2, clone.getFieldMappings().size());
    assertFalse(clone.getFieldMappings().get(0) == original.getFieldMappings().get(0));
  }

  @Test
  void testSearchRoundTrip() throws Exception {
    VectorStoreSearchMeta original = new VectorStoreSearchMeta();
    original.setDefault();
    original.setConnection("weaviate");
    original.setCollection("docs");
    original.setEmbeddingField("question_vector");
    original.setTopK("3");
    original.setMetric(VectorDistanceMetric.L2);
    original.setMinScore("0.25");
    original.setEatingRowOnNoMatch(true);
    original.setFilters(List.of(new VectorStoreSearchFilter("category", "wanted", true)));
    original.setReturnFields(
        List.of(new VectorStoreReturnField("year", "doc_year", VectorFieldType.INTEGER)));

    VectorStoreSearchMeta copy = roundTrip(original, VectorStoreSearchMeta.class);
    assertEquals("weaviate", copy.getConnection());
    assertEquals("question_vector", copy.getEmbeddingField());
    assertEquals("3", copy.getTopK());
    assertEquals(VectorDistanceMetric.L2, copy.getMetric());
    assertEquals("0.25", copy.getMinScore());
    assertTrue(copy.isEatingRowOnNoMatch());
    assertEquals("category", copy.getFilters().get(0).getFieldName());
    assertEquals("wanted", copy.getFilters().get(0).getStreamField());
    assertTrue(copy.getFilters().get(0).isSkipIfEmpty());
    assertEquals("doc_year", copy.getReturnFields().get(0).getOutputField());
    assertEquals(VectorFieldType.INTEGER, copy.getReturnFields().get(0).getType());
  }

  @Test
  void testUpsertCheck() {
    VectorStoreUpsertMeta meta = new VectorStoreUpsertMeta();
    meta.setDefault();
    meta.setConnection("qdrant");
    meta.setFieldMappings(
        List.of(
            new VectorStoreFieldMapping("content", "chunk_text", false),
            new VectorStoreFieldMapping("1st", "chunk_text", false)));
    IRowMeta prev = new RowMeta();
    for (String name : new String[] {"document_id", "chunk_index", "chunk_text", "embedding"}) {
      prev.addValueMeta(new ValueMetaString(name));
    }
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        null,
        new TransformMeta("upsert", meta),
        prev,
        null,
        null,
        null,
        new Variables(),
        null);
    List<String> errors =
        remarks.stream()
            .filter(r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR)
            .map(ICheckResult::getText)
            .toList();
    assertEquals(2, errors.size(), errors.toString());
    assertTrue(errors.get(0).contains("content"));
    assertTrue(errors.get(1).contains("1st"));
  }

  /** Every persisted property has a widget, and every widget text resolves. */
  @Test
  void testWidgets() {
    for (Class<?> metaClass : List.of(VectorStoreUpsertMeta.class, VectorStoreSearchMeta.class)) {
      for (Field field : metaClass.getDeclaredFields()) {
        if (field.getAnnotation(HopMetadataProperty.class) == null
            || List.class.isAssignableFrom(field.getType())) {
          continue;
        }
        GuiWidgetElement widget = field.getAnnotation(GuiWidgetElement.class);
        assertNotNull(widget, metaClass.getSimpleName() + "." + field.getName() + " has no widget");
        for (String text : new String[] {widget.label(), widget.toolTip(), widget.group()}) {
          String translated = TranslateUtil.translate(text, metaClass);
          assertFalse(
              translated.startsWith("!") && translated.endsWith("!"),
              metaClass.getSimpleName() + "." + field.getName() + ": " + translated);
        }
      }
    }
  }
}
