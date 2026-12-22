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

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.variables.IVariables;

/**
 * The parameters and variables of a logged pipeline or workflow, as the Pipeline Logging and
 * Workflow Logging transforms output them: a JSON object of name to value, sorted by name. Values
 * are output as they are: nothing is masked.
 */
public final class LoggedValues {

  private LoggedValues() {}

  /**
   * The parameters of the logged pipeline or workflow, with the value it runs with: the value it
   * was given or else its default. These are the parameters it declares and the ones its caller
   * passes to it without them being declared: the Pipeline and Workflow actions add those.
   *
   * @param logged the pipeline or workflow engine being logged
   */
  public static <T extends IVariables & INamedParameters> ObjectNode parameters(T logged)
      throws HopException {
    Map<String, String> values = new TreeMap<>();
    for (String name : logged.listParameters()) {
      String value = logged.getVariable(name);
      if (value == null) {
        value = logged.getParameterValue(name);
        if (StringUtils.isEmpty(value)) {
          value = logged.getParameterDefault(name);
        }
      }
      values.put(name, value);
    }
    return toJson(values);
  }

  /**
   * The variables of the logged pipeline or workflow whose names match the pattern as a whole.
   *
   * @param logged the variables of the pipeline or workflow being logged
   * @param pattern a regular expression, already resolved. Empty, or still holding a variable the
   *     logged pipeline or workflow does not set, means no variables at all and gives null.
   * @return the matching variables, or null when there is no pattern
   * @throws HopException when the pattern is not a valid regular expression
   */
  public static ObjectNode variables(IVariables logged, String pattern) throws HopException {
    if (!hasPattern(pattern)) {
      return null;
    }
    Pattern compiled;
    try {
      compiled = Pattern.compile(pattern);
    } catch (PatternSyntaxException e) {
      throw new HopException(invalidPatternMessage(pattern), e);
    }
    Map<String, String> values = new TreeMap<>();
    for (String name : logged.getVariableNames()) {
      if (compiled.matcher(name).matches()) {
        values.put(name, logged.getVariable(name));
      }
    }
    return toJson(values);
  }

  /**
   * Checks the pattern as it can be checked where the logging pipeline is edited.
   *
   * @param pattern the pattern, resolved as far as possible
   * @return why the pattern is not a valid regular expression, or null when it is, is empty, or
   *     still holds a variable that only the logged pipeline or workflow sets
   */
  public static String checkPattern(String pattern) {
    if (!hasPattern(pattern)) {
      return null;
    }
    try {
      Pattern.compile(pattern);
      return null;
    } catch (PatternSyntaxException e) {
      return invalidPatternMessage(pattern) + ": " + e.getDescription();
    }
  }

  /**
   * A copy of a JSON value for each row, when one log event gives several rows: a transform
   * downstream that changes the value of one row then leaves the others alone.
   */
  public static Object copy(Object value) {
    return value instanceof ObjectNode node ? node.deepCopy() : value;
  }

  /** An unresolved variable stays in the pattern as it is: that is no pattern, not a bad one */
  private static boolean hasPattern(String pattern) {
    return StringUtils.isNotEmpty(pattern) && !pattern.contains("${");
  }

  private static String invalidPatternMessage(String pattern) {
    return "The variables to include, '" + pattern + "', is not a valid regular expression";
  }

  private static ObjectNode toJson(Map<String, String> values) {
    ObjectNode node = JsonNodeFactory.instance.objectNode();
    values.forEach(node::put);
    return node;
  }
}
