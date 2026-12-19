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

package org.apache.hop.ui.core.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Composite;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Two editors of the same metadata object are equal. They must hash alike, and an editor must keep
 * its hash while it is being edited, or a set of open editors loses track of it.
 */
@Tag("uitest")
class MetadataEditorHashCodeUiTest extends SwtBotTestBase {

  @Test
  void editorsOfTheSameMetadataHashAlikeAndKeepTheirHashWhileEditing() {
    PartitionSchema schema = new PartitionSchema();
    schema.setName("partitions");

    // The editor reports a change to the metadata perspective, which only exists in a running GUI.
    try (MockedStatic<MetadataPerspective> perspective = mockStatic(MetadataPerspective.class)) {
      perspective
          .when(MetadataPerspective::getInstance)
          .thenReturn(mock(MetadataPerspective.class));
      HopGui hopGui = mock(HopGui.class);
      when(hopGui.getDisplay()).thenReturn(display);
      @SuppressWarnings("unchecked")
      MetadataManager<PartitionSchema> manager = mock(MetadataManager.class);

      MetadataEditor<PartitionSchema> first = new Editor(hopGui, manager, schema);
      MetadataEditor<PartitionSchema> second = new Editor(hopGui, manager, schema);

      assertEquals(first, second);
      assertEquals(first.hashCode(), second.hashCode());

      Set<MetadataEditor<?>> openEditors = new HashSet<>(List.of(first));
      first.setChanged();
      first.markAsNew();

      assertTrue(openEditors.contains(first), "a changed editor is still found");
      assertTrue(openEditors.contains(second));
    }
  }

  private static final class Editor extends MetadataEditor<PartitionSchema> {
    Editor(HopGui hopGui, MetadataManager<PartitionSchema> manager, PartitionSchema metadata) {
      super(hopGui, manager, metadata);
    }

    @Override
    public void createControl(Composite parent) {
      // No widgets needed
    }

    @Override
    public void setWidgetsContent() {
      // No widgets needed
    }

    @Override
    public void getWidgetsContent(PartitionSchema meta) {
      // No widgets needed
    }
  }
}
