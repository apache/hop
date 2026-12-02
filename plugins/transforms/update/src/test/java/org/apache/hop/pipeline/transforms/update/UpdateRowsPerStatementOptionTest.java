/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.update;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.Test;

/**
 * A new Update transform asks for 100 rows per statement; one saved before the option existed keeps
 * updating one row per statement, and a saved value is kept and resolved.
 */
class UpdateRowsPerStatementOptionTest {

  private static UpdateMeta load(String transformXml) throws Exception {
    String tag = TransformMeta.XML_TAG;
    UpdateMeta meta = new UpdateMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(
            XmlHandler.openTag(tag) + transformXml + XmlHandler.closeTag(tag), tag),
        UpdateMeta.class,
        meta,
        null);
    return meta;
  }

  @Test
  void aNewUpdateTransformAsksForAHundredRowsPerStatement() {
    UpdateMeta meta = new UpdateMeta();
    meta.setDefault();
    assertEquals("100", meta.getRowsPerStatement());
    assertEquals(100, meta.getRowsPerStatement(new Variables()));
  }

  @Test
  void aPipelineSavedBeforeTheOptionExistedKeepsOneRowPerStatement() throws Exception {
    UpdateMeta meta = load("<commit>100</commit><use_batch>Y</use_batch>");
    assertTrue(meta.isUseBatchUpdate());
    assertNull(meta.getRowsPerStatement());
    assertEquals(1, meta.getRowsPerStatement(new Variables()));
  }

  @Test
  void savedRowsPerStatementAreKeptAndResolved() throws Exception {
    UpdateMeta meta = load("<use_batch>Y</use_batch><rows_per_statement>${N}</rows_per_statement>");
    assertEquals("${N}", meta.getRowsPerStatement());
    Variables variables = new Variables();
    variables.setVariable("N", "25");
    assertEquals(25, meta.getRowsPerStatement(variables));
    variables.setVariable("N", "0");
    assertEquals(1, meta.getRowsPerStatement(variables), "less than one is one");
    variables.setVariable("N", "many");
    assertEquals(1, meta.getRowsPerStatement(variables), "not a number is one");
    variables.setVariable("N", "");
    assertEquals(1, meta.getRowsPerStatement(variables), "blank is one");
  }

  @Test
  void theOptionIsSavedAndLoadedAgain() throws Exception {
    UpdateMeta meta = new UpdateMeta();
    meta.setDefault();
    meta.setRowsPerStatement("250");
    String xml = XmlMetadataUtil.serializeObjectToXml(meta);
    assertTrue(xml.contains("<rows_per_statement>250</rows_per_statement>"), xml);
    assertEquals("250", load(xml).getRowsPerStatement());
    assertFalse(load(xml).isSkipLookup());
  }
}
