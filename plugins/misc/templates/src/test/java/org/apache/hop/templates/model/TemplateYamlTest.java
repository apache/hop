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

package org.apache.hop.templates.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.templates.TemplateFixtures;
import org.junit.jupiter.api.Test;

class TemplateYamlTest {

  @Test
  void readsADescriptor() throws Exception {
    TemplateDescriptor descriptor =
        TemplateYaml.readDescriptor(TemplateFixtures.itemsDescriptor("load-files", "1.2.0"), "t");
    assertEquals("load-files", descriptor.getId());
    assertEquals("1.2.0", descriptor.getVersion());
    assertEquals(TemplateType.ITEMS, descriptor.getType());
    assertEquals(2, descriptor.getVariables().size());
    TemplateVariable folder = descriptor.findVariable("SOURCE_FOLDER");
    assertEquals("/data/in", folder.getDefaultValue());
    assertEquals(VariableScope.PROJECT, folder.effectiveScope());
    TemplateVariable password = descriptor.findVariable("DB_PASSWORD");
    assertTrue(password.isSecret());
    assertEquals(VariableScope.ENVIRONMENT, password.effectiveScope());
  }

  @Test
  void aSecretStaysInTheEnvironmentWhateverItsScope() throws Exception {
    TemplateVariable variable = new TemplateVariable();
    variable.setSecret(true);
    variable.setScope(VariableScope.PROJECT);
    assertEquals(VariableScope.ENVIRONMENT, variable.effectiveScope());
  }

  @Test
  void versionsStayText() throws Exception {
    TemplateDescriptor descriptor =
        TemplateYaml.readDescriptor(
            "kind: hop-template\nid: x\nversion: 1.10\nhop:\n  min: 2.20\n", "t");
    assertEquals("1.10", descriptor.getVersion());
    assertEquals("2.20", descriptor.getHop().getMin());
    TemplateCatalog catalog =
        TemplateYaml.readCatalog(
            "kind: hop-template-catalog\ntemplates:\n  - id: x\n    version: 2.0\n    size: 863\n",
            "t");
    assertEquals("2.0", catalog.getTemplates().get(0).getVersion());
    assertEquals(863L, catalog.getTemplates().get(0).getSize());
  }

  @Test
  void refusesOtherKinds() {
    assertThrows(
        HopException.class,
        () -> TemplateYaml.readDescriptor("kind: hop-template-catalog\nid: x\n", "t"));
    assertThrows(HopException.class, () -> TemplateYaml.readCatalog("kind: hop-template\n", "t"));
    assertThrows(HopException.class, () -> TemplateYaml.readDescriptor("- a\n- b\n", "t"));
  }

  @Test
  void refusesDuplicateKeys() {
    assertThrows(
        HopException.class,
        () -> TemplateYaml.readDescriptor("kind: hop-template\nid: a\nid: b\n", "t"));
  }

  @Test
  void refusesYamlTags() {
    assertThrows(
        HopException.class,
        () ->
            TemplateYaml.readDescriptor(
                "kind: hop-template\nid: !!javax.script.ScriptEngineManager [x]\n", "t"));
  }

  @Test
  void writesWhatItReads() throws Exception {
    TemplateDescriptor descriptor =
        TemplateYaml.readDescriptor(TemplateFixtures.itemsDescriptor("load-files", "1.0.0"), "t");
    String yaml = TemplateYaml.write(descriptor);
    assertTrue(yaml.contains("type: items"), yaml);
    assertTrue(yaml.contains("default: /data/in"), yaml);
    assertFalse(yaml.contains("tags:"), yaml);
    TemplateDescriptor back = TemplateYaml.readDescriptor(yaml, "t");
    assertEquals(descriptor.getVariables().size(), back.getVariables().size());
    assertEquals("load-files", back.getId());
  }
}
