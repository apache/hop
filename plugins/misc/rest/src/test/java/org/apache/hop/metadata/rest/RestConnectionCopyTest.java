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
package org.apache.hop.metadata.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;

/**
 * The copy constructor copies every field. The fields are filled by reflection, so a field added
 * later without a line in the copy constructor fails this test.
 */
class RestConnectionCopyTest {

  @Test
  void aCopyHasEveryFieldOfTheOriginal() throws Exception {
    RestConnection defaults = new RestConnection();
    RestConnection original = new RestConnection();
    original.setName("api");
    original.setVirtualPath("/apis");
    List<Field> fields = stateFields();
    for (Field field : fields) {
      Object value = sampleValue(field, field.get(defaults));
      assertNotEquals(field.get(defaults), value, field.getName());
      field.set(original, value);
    }

    RestConnection copy = new RestConnection(original);

    assertEquals("api", copy.getName());
    assertEquals("/apis", copy.getVirtualPath());
    for (Field field : fields) {
      if (field.getType() == List.class) {
        continue;
      }
      assertEquals(field.get(original), field.get(copy), field.getName());
    }
  }

  @Test
  void aCopyHasHeadersOfItsOwn() {
    RestConnection original = new RestConnection();
    original.getHeaders().add(new RestConnectionHeader("X-Api-Key", "secret"));

    RestConnection copy = new RestConnection(original);

    assertEquals(1, copy.getHeaders().size());
    assertNotSame(original.getHeaders().get(0), copy.getHeaders().get(0));
    assertEquals("X-Api-Key", copy.getHeaders().get(0).getName());
    assertEquals("secret", copy.getHeaders().get(0).getValue());
  }

  @Test
  void aCopyUsesTheSameVariables() {
    IVariables variables = new Variables();
    RestConnection original = new RestConnection(variables);

    assertSame(variables, new RestConnection(original).getVariables());
  }

  private static List<Field> stateFields() {
    List<Field> fields = new ArrayList<>();
    for (Field field : RestConnection.class.getDeclaredFields()) {
      int modifiers = field.getModifiers();
      if (Modifier.isStatic(modifiers) || Modifier.isTransient(modifiers)) {
        continue;
      }
      field.setAccessible(true);
      fields.add(field);
    }
    return fields;
  }

  private static Object sampleValue(Field field, Object defaultValue) {
    Class<?> type = field.getType();
    if (type == String.class) {
      return field.getName() + "-value";
    }
    if (type == boolean.class) {
      return !((Boolean) defaultValue);
    }
    if (type == int.class) {
      return field.getName().length();
    }
    if (type.isEnum()) {
      for (Object constant : type.getEnumConstants()) {
        if (constant != defaultValue) {
          return constant;
        }
      }
    }
    if (type == IVariables.class) {
      return new Variables();
    }
    if (type == List.class) {
      return new ArrayList<>(List.of(new RestConnectionHeader("X-Test", "yes")));
    }
    throw new IllegalStateException(
        "Give field " + field.getName() + " of type " + type.getName() + " a sample value");
  }
}
