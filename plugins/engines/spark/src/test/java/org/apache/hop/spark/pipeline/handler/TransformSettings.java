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

package org.apache.hop.spark.pipeline.handler;

import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hop.core.Condition;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.pipeline.transform.BaseTransformMeta;

/**
 * The settings of a transform's metadata class: every field with {@link HopMetadataProperty}, as a
 * path of field names. A field whose class has settings of its own (an element of a list, a group
 * of settings) gives the paths of those settings: {@code outputFields.trimType}.
 */
final class TransformSettings {

  private TransformSettings() {}

  static Set<String> of(Class<?> metaClass) {
    Set<String> paths = new TreeSet<>();
    collect(metaClass, "", paths, new TreeSet<>());
    return paths;
  }

  private static void collect(Class<?> type, String prefix, Set<String> paths, Set<String> seen) {
    if (!seen.add(type.getName())) {
      // A class that contains itself
      return;
    }
    for (Class<?> c = type;
        c != null && c != Object.class && c != BaseTransformMeta.class;
        c = c.getSuperclass()) {
      for (Field field : c.getDeclaredFields()) {
        if (!field.isAnnotationPresent(HopMetadataProperty.class)) {
          continue;
        }
        String path = prefix + field.getName();
        Class<?> element = elementClass(field);
        if (element != null && hasSettings(element)) {
          collect(element, path + ".", paths, new TreeSet<>(seen));
        } else {
          paths.add(path);
        }
      }
    }
  }

  /** The class of the field's value, or of a list's elements. */
  private static Class<?> elementClass(Field field) {
    Type type = field.getGenericType();
    if (type instanceof ParameterizedType parameterized
        && Collection.class.isAssignableFrom(field.getType())) {
      Type argument = parameterized.getActualTypeArguments()[0];
      return argument instanceof Class<?> c ? c : null;
    }
    return field.getType();
  }

  private static boolean hasSettings(Class<?> type) {
    if (type.isPrimitive()
        || type.isEnum()
        || type.getName().startsWith("java.")
        || type == Condition.class) {
      // A condition is one setting: SparkConditions translates it as a whole
      return false;
    }
    for (Class<?> c = type; c != null && c != Object.class; c = c.getSuperclass()) {
      for (Field field : c.getDeclaredFields()) {
        if (field.isAnnotationPresent(HopMetadataProperty.class)) {
          return true;
        }
      }
    }
    return false;
  }
}
