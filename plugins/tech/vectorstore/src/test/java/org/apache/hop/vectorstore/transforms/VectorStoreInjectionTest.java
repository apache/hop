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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.injection.bean.BeanInjectionInfo;
import org.apache.hop.vectorstore.transforms.search.VectorStoreSearchMeta;
import org.apache.hop.vectorstore.transforms.upsert.VectorStoreUpsertMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Metadata injection: every property under a key of its own, with a description. */
class VectorStoreInjectionTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  /** A key that two properties share keeps only one of them in the map. */
  private static void assertNoSharedKeys(BeanInjectionInfo<?> info) {
    int inGroups = info.getGroups().stream().mapToInt(group -> group.getProperties().size()).sum();
    assertEquals(inGroups, info.getProperties().size(), info.getProperties().keySet().toString());
  }

  /** The properties of the lists (filters, returned fields, mappings) are described. */
  private static void assertDescribed(BeanInjectionInfo<?> info) {
    for (BeanInjectionInfo<?>.Property property : info.getProperties().values()) {
      if (property.getGroupKey() == null || property.getGroupKey().isEmpty()) {
        continue;
      }
      String description = property.getTranslatedDescription();
      assertFalse(
          description == null || description.isEmpty() || description.startsWith("!"),
          property.getKey() + ": '" + description + "'");
    }
  }

  @Test
  void testSearchFiltersAndReturnFieldsHaveKeysOfTheirOwn() {
    BeanInjectionInfo<VectorStoreSearchMeta> info =
        new BeanInjectionInfo<>(VectorStoreSearchMeta.class);
    assertNoSharedKeys(info);
    assertDescribed(info);
    Map<String, BeanInjectionInfo<VectorStoreSearchMeta>.Property> properties =
        info.getProperties();
    for (String key :
        new String[] {
          "FILTER_FIELD",
          "FILTER_STREAM",
          "FILTER_SKIP_IF_EMPTY",
          "FILTER_TYPE",
          "RETURN_FIELD",
          "RETURN_OUTPUT",
          "RETURN_TYPE"
        }) {
      assertTrue(properties.containsKey(key), key + " in " + properties.keySet());
    }
    assertEquals("FILTERS", properties.get("FILTER_FIELD").getGroupKey());
    assertEquals("RETURN_FIELDS", properties.get("RETURN_FIELD").getGroupKey());
  }

  @Test
  void testUpsertMappingsHaveKeysOfTheirOwn() {
    BeanInjectionInfo<VectorStoreUpsertMeta> info =
        new BeanInjectionInfo<>(VectorStoreUpsertMeta.class);
    assertNoSharedKeys(info);
    assertDescribed(info);
  }
}
