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

package org.apache.hop.execution.context;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.IExtensionData;

/**
 * Provisions declared execution attributes before a component's {@code init()} runs.
 *
 * <p>For every field annotated with {@link ExecutionAttribute} on the configuration object (a
 * transform Meta or an action), the corresponding no-argument getter is invoked and the scalar is
 * merged into the component's flat attribute map under {@link ExecutionContexts
 * #ATTRIBUTES_EXTENSION_DATA_KEY}. The getter is never called twice per provisioning and the
 * existing map is preserved: components may add computed values afterwards.
 *
 * <p>Automatic values keep the same scalar contract as the rest of the catalog: enum constant
 * names, normalized Long, Boolean, finite Double, truncated String. Null getter results and
 * unsupported scalars are omitted without failing the component.
 */
public final class ExecutionAttributes {

  private static final String EXPORTABLE_KEY = "hop.execution.attributes.exportable";
  private static final int MAX_ATTRIBUTES = 64;
  private static final int MAX_KEY_LENGTH = 128;
  private static final int MAX_STRING_LENGTH = 256;

  private static final ExportSnapshot EMPTY = new ExportSnapshot(Map.of());

  /** A validated, immutable set of producer-approved export values. */
  public static final class ExportSnapshot {
    private final Map<String, Object> values;

    private ExportSnapshot(final Map<String, Object> values) {
      this.values = values;
    }

    public Map<String, Object> values() {
      return values;
    }
  }

  private ExecutionAttributes() {}

  /** Publishes the declared attributes of {@code config} onto {@code target}. */
  public static void publish(IExtensionData target, Object config) {
    if (target == null || config == null) {
      return;
    }
    Map<String, Object> declared = new LinkedHashMap<>();
    for (Class<?> type = config.getClass(); type != null; type = type.getSuperclass()) {
      for (Field field : type.getDeclaredFields()) {
        ExecutionAttribute annotation = field.getAnnotation(ExecutionAttribute.class);
        if (annotation == null) {
          continue;
        }
        Object value = getterValue(config, field);
        if (value == null) {
          continue;
        }
        Object scalar = normalize(annotation.key(), value);
        if (scalar != null) {
          declared.put(annotation.key(), scalar);
        }
      }
    }
    if (declared.isEmpty()) {
      return;
    }
    merge(target, declared);
  }

  /**
   * Merges {@code attributes} into the target's flat execution attribute map. A null value omits
   * the attribute, removing any previous value for that key.
   */
  public static void merge(IExtensionData target, Map<String, Object> attributes) {
    if (target == null || attributes == null || attributes.isEmpty()) {
      return;
    }
    Object existing =
        target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
    @SuppressWarnings("unchecked")
    Map<String, Object> merged =
        existing instanceof Map
            ? new LinkedHashMap<>((Map<String, Object>) existing)
            : new LinkedHashMap<>();
    for (var entry : attributes.entrySet()) {
      if (entry.getValue() == null) {
        merged.remove(entry.getKey());
      } else {
        merged.put(entry.getKey(), entry.getValue());
      }
    }
    target.getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, merged);
  }

  /**
   * Merges one attribute into the target's flat execution attribute map. A null value omits the
   * attribute, removing any previous value for that key.
   */
  public static void merge(IExtensionData target, String key, Object value) {
    merge(target, Collections.singletonMap(key, value));
  }

  /**
   * Publishes explicitly exportable values and their scalar equivalents in the local flat map. Use
   * stable custom keys (for example {@code hop.transform.my_plugin.row_count}); never derive keys
   * from configuration or row data. Ordinary {@link #merge} does not opt in to export. Values are
   * span-only metadata, not resource attributes, log fields or metric dimensions. Producers must
   * explicitly select non-sensitive, bounded-cardinality values. Key names do not determine types:
   * booleans, integral wrappers, finite floats and doubles, bounded strings and real enum constants
   * are accepted. Hop-owned keys remain reserved.
   */
  public static void mergeExportable(final IExtensionData target, final Map<String, ?> attributes) {
    if (target == null || attributes == null || attributes.isEmpty()) {
      return;
    }
    final var extensionData = target.getExtensionDataMap();
    final var merged = new LinkedHashMap<>(exportableSnapshot(target).values());
    final var local = new LinkedHashMap<String, Object>();
    int inspected = 0;
    for (final var entry : attributes.entrySet()) {
      if (++inspected > MAX_ATTRIBUTES) {
        break;
      }
      final var key = entry.getKey();
      if (!validComponentKey(key)) {
        continue;
      }
      final var value = exportScalar(key, entry.getValue());
      if (value == null) {
        merged.remove(key);
      } else if (merged.size() < MAX_ATTRIBUTES || merged.containsKey(key)) {
        merged.put(key, value);
        local.put(key, value);
      }
    }
    extensionData.put(EXPORTABLE_KEY, new ExportSnapshot(Map.copyOf(merged)));
    merge(target, local);
  }

  /** Immutable, clone-independent snapshot for observers. Unmarked local values are excluded. */
  public static ExportSnapshot exportableSnapshot(final IExtensionData target) {
    if (target != null
        && target.getExtensionDataMap() != null
        && target.getExtensionDataMap().get(EXPORTABLE_KEY) instanceof ExportSnapshot exported) {
      return exported;
    }
    return EMPTY;
  }

  private static Object exportScalar(final String key, final Object value) {
    final var scalar = normalize(key, value);
    return scalar instanceof String text && text.length() > MAX_STRING_LENGTH ? null : scalar;
  }

  private static boolean validComponentKey(final String key) {
    if (key == null || key.isBlank() || key.length() > MAX_KEY_LENGTH || key.equals("hop")) {
      return false;
    }
    if (!key.startsWith("hop.")) {
      return true;
    }
    // Reserve Hop identity and infrastructure keys while allowing custom component namespaces.
    for (final var prefix : new String[] {"hop.action.", "hop.transform."}) {
      if (key.startsWith(prefix)) {
        final var namespaceEnd = key.indexOf('.', prefix.length());
        return namespaceEnd > prefix.length()
            && namespaceEnd < key.length() - 1
            && !key.substring(prefix.length(), namespaceEnd).equals("plugin");
      }
    }
    return false;
  }

  /** Bounded immutable snapshot of normalized scalars, without retaining the component. */
  public static Map<String, Object> snapshot(final IExtensionData target) {
    if (target == null
        || target.getExtensionDataMap() == null
        || !(target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY)
            instanceof Map<?, ?> raw)) {
      return Map.of();
    }
    final var snapshot = new LinkedHashMap<String, Object>();
    int inspected = 0;
    for (final var entry : raw.entrySet()) {
      if (++inspected > 64) {
        break;
      }
      if (entry.getKey() instanceof String key && !key.isBlank() && key.length() <= 128) {
        final var value = normalize(key, entry.getValue());
        if (value != null && !(value instanceof String text && text.length() > 256)) {
          snapshot.put(key, value);
        }
      }
    }
    return Map.copyOf(snapshot);
  }

  private static Object getterValue(Object config, Field field) {
    String base = capitalize(field.getName());
    String[] candidates =
        field.getType() == boolean.class || field.getType() == Boolean.class
            ? new String[] {"is" + base, "get" + base}
            : new String[] {"get" + base, "is" + base};
    for (String name : candidates) {
      try {
        Method method = config.getClass().getMethod(name);
        if (!Modifier.isStatic(method.getModifiers())) {
          return method.invoke(config);
        }
      } catch (NoSuchMethodException e) {
        // try the next candidate
      } catch (ReflectiveOperationException e) {
        return null;
      }
    }
    // no direct accessor: leave it to the component's own computation
    return null;
  }

  private static String capitalize(String name) {
    if (name.isEmpty()) {
      return name;
    }
    return Character.toUpperCase(name.charAt(0)) + name.substring(1);
  }

  private static Object normalize(String key, Object value) {
    if (value instanceof Enum<?> e) {
      return e.name();
    }
    if (value instanceof Byte
        || value instanceof Short
        || value instanceof Integer
        || value instanceof Long) {
      return ((Number) value).longValue();
    }
    if (value instanceof Float f) {
      return Double.isFinite(f) ? Double.valueOf(f) : null;
    }
    if (value instanceof Double d) {
      return Double.isFinite(d) ? d : null;
    }
    if (value instanceof Boolean || value instanceof String) {
      return value;
    }
    return null;
  }
}
