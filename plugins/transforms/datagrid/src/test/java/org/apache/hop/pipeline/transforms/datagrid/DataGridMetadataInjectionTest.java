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

package org.apache.hop.pipeline.transforms.datagrid;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.metadata.inject.HopMetadataInjector;
import org.junit.jupiter.api.Test;

class DataGridMetadataInjectionTest {

  @Test
  void injectsSingleColumnWithoutMappingASplitter() throws Exception {
    assertEquals(List.of("single value"), injectRow(List.of("injectionDatalines"), "single value"));
  }

  @Test
  void usesCommaWhenNoSplitterIsMapped() throws Exception {
    assertEquals(List.of("left", "right"), injectRow(List.of("injectionDatalines"), "left,right"));
  }

  @Test
  void usesCommaWhenSplitterIsEmpty() throws Exception {
    assertEquals(
        List.of("left", "right"),
        injectRow(List.of("injectionDatalines", "splitter"), "left,right", ""));
  }

  @Test
  void usesCustomSplitterRegardlessOfMappingOrder() throws Exception {
    List<String> expected = List.of("left,part", "right");
    assertEquals(
        expected, injectRow(List.of("injectionDatalines", "splitter"), "left,part;right", ";"));
    assertEquals(
        expected, injectRow(List.of("splitter", "injectionDatalines"), ";", "left,part;right"));
  }

  private static List<String> injectRow(List<String> keys, String... values) throws Exception {
    RowMeta rowMeta = new RowMeta();
    for (String key : keys) {
      rowMeta.addValueMeta(new ValueMetaString(key));
    }
    RowBuffer rows = new RowBuffer(rowMeta);
    rows.addRow((Object[]) values);

    DataGridMeta meta = new DataGridMeta();
    HopMetadataInjector.inject(null, meta, Map.of(), Map.of("data", rows));

    assertEquals(1, meta.getDataLines().size());
    return meta.getDataLines().get(0).getDatalines();
  }
}
