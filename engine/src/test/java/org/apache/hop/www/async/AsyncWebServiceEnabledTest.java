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

package org.apache.hop.www.async;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Decides whether an asynchronous web service is enabled with a variable, issue #5963 */
class AsyncWebServiceEnabledTest {

  private static AsyncWebService service(boolean enabled, String enabledVariable) {
    AsyncWebService webService = new AsyncWebService();
    webService.setEnabled(enabled);
    webService.setEnabledVariable(enabledVariable);
    return webService;
  }

  private static IVariables variables(String value) {
    IVariables variables = new Variables();
    if (value != null) {
      variables.setVariable("ASYNC_ENABLED", value);
    }
    return variables;
  }

  @Test
  void noVariableUsesCheckbox() throws HopException {
    assertTrue(service(true, null).resolveEnabled(variables(null)));
    assertFalse(service(false, null).resolveEnabled(variables(null)));
    assertTrue(service(true, "").resolveEnabled(variables(null)));
    assertFalse(service(false, "").resolveEnabled(variables(null)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Y", "y", "YES", "yes", "TRUE", "True", "t", "1", " Y "})
  void trueValuesEnableADisabledService(String value) throws HopException {
    assertTrue(service(false, "${ASYNC_ENABLED}").resolveEnabled(variables(value)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"N", "n", "NO", "no", "FALSE", "False", "f", "0", " N "})
  void falseValuesDisableAnEnabledService(String value) throws HopException {
    assertFalse(service(true, "${ASYNC_ENABLED}").resolveEnabled(variables(value)));
  }

  @Test
  void unsetOrEmptyVariableUsesCheckbox() throws HopException {
    assertTrue(service(true, "${ASYNC_ENABLED}").resolveEnabled(variables(null)));
    assertFalse(service(false, "${ASYNC_ENABLED}").resolveEnabled(variables(null)));
    assertTrue(service(true, "${ASYNC_ENABLED}").resolveEnabled(variables("")));
    assertFalse(service(false, "${ASYNC_ENABLED}").resolveEnabled(variables("  ")));
  }

  @Test
  void literalValueDecides() throws HopException {
    assertFalse(service(true, "N").resolveEnabled(variables(null)));
    assertTrue(service(false, "Y").resolveEnabled(variables(null)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"maybe", "enabled", "2", "YESS"})
  void invalidValueFails(String value) {
    AsyncWebService webService = service(true, "${ASYNC_ENABLED}");
    IVariables variables = variables(value);
    HopException e = assertThrows(HopException.class, () -> webService.resolveEnabled(variables));
    assertTrue(e.getMessage().contains("'" + value + "'"), e.getMessage());
    assertTrue(e.getMessage().contains("'${ASYNC_ENABLED}'"), e.getMessage());
  }

  @Test
  void enabledVariableIsNullByDefault() {
    assertNull(new AsyncWebService().getEnabledVariable());
  }
}
