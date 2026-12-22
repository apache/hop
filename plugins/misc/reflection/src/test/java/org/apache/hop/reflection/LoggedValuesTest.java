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

package org.apache.hop.reflection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.parameters.INamedParameterDefinitions;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.parameters.NamedParameters;
import org.apache.hop.core.parameters.UnknownParamException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;

class LoggedValuesTest {

  @Test
  void parametersHoldTheValueTheyRunWithSortedByName() throws Exception {
    Engine engine = new Engine();
    engine.addParameterDefinition("ZETA", "z-default", "");
    engine.addParameterDefinition("ALPHA", "a-default", "");
    engine.addParameterDefinition("GIVEN", "g-default", "");
    engine.setParameterValue("GIVEN", "g-given");
    // A running engine has its parameters as variables: ALPHA was activated with another value
    engine.setVariable("ALPHA", "a-active");

    assertEquals(
        "{\"ALPHA\":\"a-active\",\"GIVEN\":\"g-given\",\"ZETA\":\"z-default\"}",
        LoggedValues.parameters(engine).toString());
  }

  @Test
  void noParametersIsAnEmptyObject() throws Exception {
    assertEquals("{}", LoggedValues.parameters(new Engine()).toString());
  }

  @Test
  void variablesAreTheOnesWhoseWholeNameMatches() throws Exception {
    IVariables variables = new Variables();
    variables.setVariable("LOG_B", "b");
    variables.setVariable("LOG_A", "a");
    variables.setVariable("CATALOG_X", "x");
    variables.setVariable("OTHER", "o");

    assertEquals(
        "{\"LOG_A\":\"a\",\"LOG_B\":\"b\"}",
        LoggedValues.variables(variables, "LOG_.*").toString());
  }

  @Test
  void anEmptyPatternGivesNoVariablesAtAll() throws Exception {
    IVariables variables = new Variables();
    variables.setVariable("LOG_A", "a");

    assertNull(LoggedValues.variables(variables, ""));
    assertNull(LoggedValues.variables(variables, null));
  }

  @Test
  void aPatternMatchingNothingIsAnEmptyObject() throws Exception {
    assertEquals("{}", LoggedValues.variables(new Variables(), "NOTHING_.*").toString());
  }

  @Test
  void anInvalidPatternSaysSo() {
    HopException e =
        assertThrows(HopException.class, () -> LoggedValues.variables(new Variables(), "LOG_(.*"));
    assertTrue(e.getMessage().contains("'LOG_(.*', is not a valid regular expression"));
  }

  @Test
  void aPatternWithAnUnsetVariableGivesNoVariables() throws Exception {
    IVariables variables = new Variables();
    variables.setVariable("LOG_A", "a");

    // Hop leaves a variable it cannot resolve as it is: that is no pattern, not an invalid one
    assertNull(LoggedValues.variables(variables, variables.resolve("${LOG_VARIABLES}")));
    assertNull(LoggedValues.variables(variables, variables.resolve("LOG_${SUFFIX}")));
  }

  @Test
  void checkPatternOnlyReportsInvalidExpressions() {
    assertNull(LoggedValues.checkPattern(null));
    assertNull(LoggedValues.checkPattern(""));
    assertNull(LoggedValues.checkPattern("LOG_.*"));
    assertNull(LoggedValues.checkPattern("${LOG_VARIABLES}"));
    String error = LoggedValues.checkPattern("LOG_(.*");
    assertTrue(error.startsWith("The variables to include, 'LOG_(.*', is not a valid"), error);
  }

  @Test
  void copyGivesEachRowItsOwnJson() throws Exception {
    IVariables variables = new Variables();
    variables.setVariable("LOG_A", "a");
    ObjectNode original = LoggedValues.variables(variables, "LOG_.*");

    ObjectNode copy = (ObjectNode) LoggedValues.copy(original);
    copy.put("LOG_B", "b");

    assertNotSame(original, copy);
    assertEquals("{\"LOG_A\":\"a\"}", original.toString());
    assertNull(LoggedValues.copy(null));
  }

  /** Variables and parameters, as a pipeline or workflow engine has them. */
  private static final class Engine extends Variables implements INamedParameters {
    private final NamedParameters parameters = new NamedParameters();

    @Override
    public void addParameterDefinition(String key, String defValue, String description)
        throws org.apache.hop.core.parameters.DuplicateParamException {
      parameters.addParameterDefinition(key, defValue, description);
    }

    @Override
    public String getParameterDescription(String key) throws UnknownParamException {
      return parameters.getParameterDescription(key);
    }

    @Override
    public String getParameterDefault(String key) throws UnknownParamException {
      return parameters.getParameterDefault(key);
    }

    @Override
    public String[] listParameters() {
      return parameters.listParameters();
    }

    @Override
    public void setParameterValue(String key, String value) throws UnknownParamException {
      parameters.setParameterValue(key, value);
    }

    @Override
    public String getParameterValue(String key) throws UnknownParamException {
      return parameters.getParameterValue(key);
    }

    @Override
    public void removeAllParameters() {
      parameters.removeAllParameters();
    }

    @Override
    public void activateParameters(IVariables variables) {
      parameters.activateParameters(variables);
    }

    @Override
    public void clearParameterValues() {
      parameters.clearParameterValues();
    }

    @Override
    public void copyParametersFromDefinitions(INamedParameterDefinitions definitions) {
      parameters.copyParametersFromDefinitions(definitions);
    }
  }
}
