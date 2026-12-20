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

package org.apache.hop.ui.hopgui.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.schema.HopSchemaExportOptions;
import org.junit.jupiter.api.Test;

class HopGuiSchemaPluginTest {

  @Test
  void aFolderAndSomethingToExportAreNeeded() {
    HopSchemaExportOptions options = new HopSchemaExportOptions();
    assertEquals(
        BaseMessages.getString(HopGuiSchemaPlugin.class, "HopGuiSchemaPlugin.NoFolder.Message"),
        HopGuiSchemaPlugin.problem(options));

    options.setFolder("/tmp/schemas");
    assertNull(HopGuiSchemaPlugin.problem(options));

    options.setMetadata(false);
    assertNull(HopGuiSchemaPlugin.problem(options));
    options.setExtensionPoints(false);
    assertNull(HopGuiSchemaPlugin.problem(options));
    options.setXmlSchemas(false);
    assertNotNull(HopGuiSchemaPlugin.problem(options));
  }
}
