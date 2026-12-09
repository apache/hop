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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.pipeline.transform.TransformSerializationTestUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DuckDbBulkLoaderMetaTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void theSettingsSurviveAnXmlRoundTrip() throws Exception {
    DuckDbBulkLoaderMeta meta =
        TransformSerializationTestUtil.testSerialization(
            "/org/apache/hop/pipeline/transforms/duckdbbulkloader/duckdb-bulk-loader-transform.xml",
            DuckDbBulkLoaderMeta.class);

    assertEquals("duckdb", meta.getConnection());
    assertEquals("staging", meta.getSchemaName());
    assertEquals("sales", meta.getTableName());
    assertTrue(meta.isTruncateTable());
    assertEquals(2, meta.getFields().size());
    assertEquals("customer", meta.getFields().get(1).getColumnName());
    assertEquals("buyer", meta.getFields().get(1).getStreamField());
  }

  @Test
  void aCloneHasItsOwnFields() {
    DuckDbBulkLoaderMeta meta = new DuckDbBulkLoaderMeta();
    meta.setTableName("sales");
    meta.getFields().add(new DuckDbBulkLoaderField("id", "order_id"));

    DuckDbBulkLoaderMeta clone = meta.clone();
    clone.getFields().get(0).setStreamField("other");

    assertEquals("sales", clone.getTableName());
    assertNotSame(meta.getFields().get(0), clone.getFields().get(0));
    assertEquals("order_id", meta.getFields().get(0).getStreamField());
  }
}
