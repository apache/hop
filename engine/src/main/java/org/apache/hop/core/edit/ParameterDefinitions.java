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

package org.apache.hop.core.edit;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.parameters.INamedParameterDefinitions;

/** Sets and deletes the parameters of a pipeline or workflow, as its properties dialog does. */
public final class ParameterDefinitions {

  private record Definition(String defaultValue, String description) {}

  private ParameterDefinitions() {}

  /**
   * Set a parameter, which is added when it isn't there.
   *
   * @param defaultValue its default value, which can be empty; null keeps the one it has
   * @param description what it is for, which can be empty; null keeps what it has
   */
  public static void set(
      INamedParameterDefinitions parameters, String name, String defaultValue, String description)
      throws HopException {
    Map<String, Definition> definitions = read(parameters);
    Definition old = definitions.getOrDefault(name, new Definition("", ""));
    definitions.put(
        name,
        new Definition(
            defaultValue != null ? defaultValue : Const.NVL(old.defaultValue(), ""),
            description != null ? description : Const.NVL(old.description(), "")));
    write(parameters, definitions);
  }

  /** Delete a parameter. Returns false when it isn't there. */
  public static boolean delete(INamedParameterDefinitions parameters, String name)
      throws HopException {
    Map<String, Definition> definitions = read(parameters);
    if (definitions.remove(name) == null) {
      return false;
    }
    write(parameters, definitions);
    return true;
  }

  private static Map<String, Definition> read(INamedParameterDefinitions parameters)
      throws HopException {
    Map<String, Definition> definitions = new LinkedHashMap<>();
    for (String name : parameters.listParameters()) {
      definitions.put(
          name,
          new Definition(
              parameters.getParameterDefault(name), parameters.getParameterDescription(name)));
    }
    return definitions;
  }

  private static void write(
      INamedParameterDefinitions parameters, Map<String, Definition> definitions)
      throws HopException {
    parameters.removeAllParameters();
    for (Map.Entry<String, Definition> entry : definitions.entrySet()) {
      parameters.addParameterDefinition(
          entry.getKey(), entry.getValue().defaultValue(), entry.getValue().description());
    }
  }
}
