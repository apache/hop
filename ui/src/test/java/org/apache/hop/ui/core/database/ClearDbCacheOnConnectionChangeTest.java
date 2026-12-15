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

package org.apache.hop.ui.core.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.stream.Stream;
import org.apache.hop.core.DbCache;
import org.apache.hop.core.DbCacheEntry;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class ClearDbCacheOnConnectionChangeTest {

  private static final DbCacheEntry CRM = new DbCacheEntry("crm", "select * from t");
  private static final DbCacheEntry DWH = new DbCacheEntry("dwh", "select * from t");

  private final DbCache cache = DbCache.getInstance();

  static Stream<IExtensionPoint<IHopMetadata>> listeners() {
    return Stream.of(new ClearDbCacheOnConnectionUpdated(), new ClearDbCacheOnConnectionDeleted());
  }

  @BeforeEach
  void fillTheCache() {
    cache.clear(null);
    cache.put(CRM, new RowMeta());
    cache.put(DWH, new RowMeta());
  }

  @AfterEach
  void emptyTheCache() {
    cache.clear(null);
  }

  @ParameterizedTest
  @MethodSource("listeners")
  void onlyTheChangedConnectionIsCleared(IExtensionPoint<IHopMetadata> listener) throws Exception {
    int generation = cache.getGeneration();
    DatabaseMeta crm = mock(DatabaseMeta.class);
    when(crm.getName()).thenReturn("crm");

    listener.callExtensionPoint(LogChannel.GENERAL, new Variables(), crm);

    assertNull(cache.get(CRM));
    assertNotNull(cache.get(DWH));
    assertNotEquals(
        generation, cache.getGeneration(), "open pipelines only drop their fields when this moves");
  }

  @ParameterizedTest
  @MethodSource("listeners")
  void otherMetadataLeavesTheCacheAlone(IExtensionPoint<IHopMetadata> listener) throws Exception {
    int generation = cache.getGeneration();
    PipelineRunConfiguration crm = new PipelineRunConfiguration();
    crm.setName("crm");

    listener.callExtensionPoint(LogChannel.GENERAL, new Variables(), crm);

    assertNotNull(cache.get(CRM));
    assertEquals(generation, cache.getGeneration());
  }

  @Test
  void theListenersAreAttachedToTheMetadataEvents() {
    assertEquals(
        HopExtensionPoint.HopGuiMetadataObjectUpdated.id,
        ClearDbCacheOnConnectionUpdated.class
            .getAnnotation(ExtensionPoint.class)
            .extensionPointId());
    assertEquals(
        HopExtensionPoint.HopGuiMetadataObjectDeleted.id,
        ClearDbCacheOnConnectionDeleted.class
            .getAnnotation(ExtensionPoint.class)
            .extensionPointId());
  }
}
