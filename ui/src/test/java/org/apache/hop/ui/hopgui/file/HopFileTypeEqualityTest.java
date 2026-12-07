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

package org.apache.hop.ui.hopgui.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.HashSet;
import java.util.List;
import org.apache.hop.ui.core.metadata.MetadataFileType;
import org.apache.hop.ui.hopgui.file.pipeline.HopPipelineFileType;
import org.apache.hop.ui.hopgui.file.workflow.HopWorkflowFileType;
import org.apache.hop.ui.hopgui.perspective.explorer.file.ExplorerFileType;
import org.junit.jupiter.api.Test;

/** File types are equal when they are of the same class, so they must hash alike too. */
class HopFileTypeEqualityTest {

  @Test
  void sameFileTypeClassIsOneEntryInASet() {
    assertOneEntry(new HopPipelineFileType(), new HopPipelineFileType());
    assertOneEntry(new MetadataFileType(), new MetadataFileType());
    assertOneEntry(new ExplorerFileType(), new ExplorerFileType());
  }

  @Test
  void differentFileTypesAreNotEqual() {
    assertNotEquals(new HopPipelineFileType(), new HopWorkflowFileType());
    assertNotEquals(new MetadataFileType(), new ExplorerFileType());
  }

  @Test
  void nullIsNotEqualAndDoesNotThrow() {
    assertFalse(new HopPipelineFileType().equals(null));
    assertFalse(new MetadataFileType().equals(null));
    assertFalse(new ExplorerFileType().equals(null));
  }

  private static void assertOneEntry(Object first, Object second) {
    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    assertEquals(1, new HashSet<>(List.of(first, second)).size());
  }
}
