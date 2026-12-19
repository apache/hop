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

package org.apache.hop.metadata.util;

import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.metadata.api.HopMetadataProperty;

/**
 * The {@link HopMetadataProperty} fields of a class, found from the class alone. Where {@link
 * HopMetadataPropertyWalker} walks the values of an object, this walks types, for what describes a
 * serialized form without an object at hand, such as a schema.
 */
public final class HopMetadataProperties {

  private HopMetadataProperties() {}

  /**
   * One serialized property of a class.
   *
   * @param field the field that holds it
   * @param annotation how it is serialized
   * @param key the key it is stored under: the annotation's key, or else the field name
   * @param itemClass for a list, the class of its items, or {@code Object} when the field doesn't
   *     name one; null for any other property
   */
  public record Property(
      Field field, HopMetadataProperty annotation, String key, Class<?> itemClass) {

    /** The declared type of the field. */
    public Class<?> type() {
      return field.getType();
    }
  }

  /**
   * The serialized properties of a class and of the classes it extends, in the order the
   * serializers find them.
   */
  public static List<Property> of(Class<?> type) {
    List<Property> properties = new ArrayList<>();
    for (Field field : ReflectionUtil.findAllFields(type)) {
      HopMetadataProperty annotation = field.getAnnotation(HopMetadataProperty.class);
      if (annotation == null) {
        continue;
      }
      String key = StringUtils.isNotEmpty(annotation.key()) ? annotation.key() : field.getName();
      Class<?> itemClass = List.class.equals(field.getType()) ? itemClass(field) : null;
      properties.add(new Property(field, annotation, key, itemClass));
    }
    return properties;
  }

  private static Class<?> itemClass(Field field) {
    if (field.getGenericType() instanceof ParameterizedType parameterized) {
      Type[] arguments = parameterized.getActualTypeArguments();
      if (arguments.length == 1 && arguments[0] instanceof Class<?> argument) {
        return argument;
      }
    }
    return Object.class;
  }
}
