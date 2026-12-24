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
 *
 */

package org.apache.hop.pipeline.transforms.metainput;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The transform writes the fields it declares, each with its own value. */
class MetadataInputTest {

  @HopMetadata(key = "metadata-input-test-thing", name = "Test thing", description = "A thing")
  public static class TestThing extends HopMetadataBase {}

  private TransformMockHelper<MetadataInputMeta, MetadataInputData> helper;

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>(
            "Metadata input", MetadataInputMeta.class, MetadataInputData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void theTypeNameGoesInTheTypeNameField() throws Exception {
    MetadataInputMeta meta = new MetadataInputMeta();
    meta.setProviderFieldName(null);
    meta.setTypeKeyFieldName(null);
    meta.setTypeNameFieldName("typeName");
    meta.setTypeDescriptionFieldName(null);
    meta.setTypeClassFieldName(null);
    meta.setNameFieldName("name");
    meta.setJsonFieldName(null);

    TestThing thing = new TestThing();
    thing.setName("one");
    @SuppressWarnings("unchecked")
    IHopMetadataSerializer<TestThing> serializer = mock(IHopMetadataSerializer.class);
    when(serializer.listObjectNames()).thenReturn(List.of("one"));
    when(serializer.load("one")).thenReturn(thing);
    IHopMetadataProvider provider = mock(IHopMetadataProvider.class);
    doReturn(List.of(TestThing.class)).when(provider).getMetadataClasses();
    doReturn(serializer).when(provider).getSerializer(TestThing.class);

    MetadataInput transform =
        new MetadataInput(
            helper.transformMeta,
            meta,
            new MetadataInputData(),
            0,
            helper.pipelineMeta,
            helper.pipeline);
    transform.setMetadataProvider(provider);
    transform.init();
    List<IRowMeta> layouts = new ArrayList<>();
    List<Object[]> rows = new ArrayList<>();
    transform.addRowListener(
        new RowAdapter() {
          @Override
          public void rowWrittenEvent(IRowMeta rowMeta, Object[] row) {
            layouts.add(rowMeta);
            rows.add(row);
          }
        });

    transform.processRow();

    assertEquals(1, rows.size());
    assertArrayEquals(new String[] {"typeName", "name"}, layouts.get(0).getFieldNames());
    assertEquals("Test thing", rows.get(0)[0]);
    assertEquals("one", rows.get(0)[1]);
  }
}
