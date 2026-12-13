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

package org.apache.hop.www.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebServiceTest {

  @Test
  void defaultConstructorAndSetters() {
    WebService ws = new WebService();
    ws.setName("svc1");
    ws.setEnabled(true);
    ws.setFilename("/path/pipeline.hpl");
    ws.setTransformName("t1");
    ws.setFieldName("f1");
    ws.setContentType("application/json");
    ws.setStatusCode("200");
    ws.setListingStatus(true);
    ws.setBodyContentVariable("bodyVar");
    ws.setRunConfigurationName("local");
    ws.setHeaderContentVariable("hdrVar");

    assertEquals("svc1", ws.getName());
    assertTrue(ws.isEnabled());
    assertEquals("/path/pipeline.hpl", ws.getFilename());
    assertEquals("t1", ws.getTransformName());
    assertEquals("f1", ws.getFieldName());
    assertEquals("application/json", ws.getContentType());
    assertEquals("200", ws.getStatusCode());
    assertTrue(ws.isListingStatus());
    assertEquals("bodyVar", ws.getBodyContentVariable());
    assertEquals("local", ws.getRunConfigurationName());
    assertEquals("hdrVar", ws.getHeaderContentVariable());
  }

  @Test
  void fullConstructor() {
    WebService ws =
        new WebService(
            "n", false, "file.hpl", "tr", "fld", "text/plain", "201", false, "b", "run", "h");
    assertEquals("n", ws.getName());
    assertFalse(ws.isEnabled());
    assertEquals("file.hpl", ws.getFilename());
    assertEquals("h", ws.getHeaderContentVariable());
  }

  private static WebService service(boolean enabled, String enabledVariable) {
    WebService ws = new WebService();
    ws.setName("svc");
    ws.setEnabled(enabled);
    ws.setEnabledVariable(enabledVariable);
    return ws;
  }

  private static IVariables variables(String value) {
    IVariables variables = new Variables();
    if (value != null) {
      variables.setVariable("WS_ENABLED", value);
    }
    return variables;
  }

  @Test
  void withoutAVariableTheCheckboxDecides() throws Exception {
    assertTrue(service(true, null).resolveEnabled(variables("N")));
    assertFalse(service(false, "").resolveEnabled(variables("Y")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Y", "y", "YES", "yes", "TRUE", "True", "T", "t", "1", " Y "})
  void aTrueValueEnablesAnUncheckedService(String value) throws Exception {
    assertTrue(service(false, "${WS_ENABLED}").resolveEnabled(variables(value)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"N", "n", "NO", "no", "FALSE", "False", "F", "f", "0", " N "})
  void aFalseValueDisablesACheckedService(String value) throws Exception {
    assertFalse(service(true, "${WS_ENABLED}").resolveEnabled(variables(value)));
  }

  @Test
  void anUnsetVariableLeavesItToTheCheckbox() throws Exception {
    assertTrue(service(true, "${WS_ENABLED}").resolveEnabled(variables(null)));
    assertFalse(service(false, "${WS_ENABLED}").resolveEnabled(variables(null)));
  }

  @Test
  void anEmptyVariableLeavesItToTheCheckbox() throws Exception {
    assertTrue(service(true, "${WS_ENABLED}").resolveEnabled(variables("")));
    assertFalse(service(false, "${WS_ENABLED}").resolveEnabled(variables("  ")));
  }

  @Test
  void aLiteralValueWorksWithoutAVariable() throws Exception {
    assertFalse(service(true, "N").resolveEnabled(new Variables()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"maybe", "ON", "2", "yes please"})
  void anInvalidValueDisablesTheServiceWithAnError(String value) {
    WebServiceException thrown =
        assertThrows(
            WebServiceException.class,
            () -> service(true, "${WS_ENABLED}").resolveEnabled(variables(value)));
    assertEquals(WebServiceException.Reason.DISABLED, thrown.getReason());
    assertTrue(thrown.getMessage().contains("${WS_ENABLED}"));
    assertFalse(
        thrown.getMessage().contains(value), "the resolved value must not reach the client");
  }
}
