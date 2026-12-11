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

package org.apache.hop.core.variables;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;
import org.apache.hop.core.config.HopResolvedSettings;
import org.apache.hop.core.logging.LogChannel;

/** Populates instance fields declared with {@link Variable}. */
public final class VariableInjector {
  private static final Pattern WORD_BOUNDARY =
      Pattern.compile("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])");

  private VariableInjector() {}

  /**
   * Resolves the exact Java field name, then its dotted and uppercase snake-case aliases, then the
   * annotation default. A null variable context selects host configuration; otherwise only the
   * supplied variable context is consulted. String values are injected unchanged. Other supported
   * types are converted and checked against any declared bounds. Invalid overrides throw unless
   * {@link Variable#fallbackOnInvalid()} is enabled. Static declarations are ignored.
   *
   * @throws IllegalArgumentException if a field cannot be injected or its value cannot be converted
   */
  public static void inject(final Object target, final IVariables variables) {
    Objects.requireNonNull(target, "target");
    for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
      for (final var field : type.getDeclaredFields()) {
        final var declaration = field.getAnnotation(Variable.class);
        if (declaration == null || Modifier.isStatic(field.getModifiers())) {
          continue;
        }
        if (Modifier.isFinal(field.getModifiers()) || !field.trySetAccessible()) {
          throw new IllegalArgumentException("Cannot inject variable field " + field);
        }
        final Object defaultValue;
        try {
          defaultValue = convert(field, declaration, declaration.value());
        } catch (final IllegalArgumentException e) {
          throw new IllegalArgumentException("Invalid @Variable default for " + field);
        }
        Object value = defaultValue;
        for (final var alias : aliases(field.getName())) {
          final var configured =
              variables == null
                  ? HopResolvedSettings.resolveConfiguredString(alias)
                  : variables.getVariable(alias);
          if (configured != null) {
            try {
              value = convert(field, declaration, configured);
            } catch (final IllegalArgumentException e) {
              // Do not include the rejected value or conversion exception: it may be a secret.
              if (!declaration.fallbackOnInvalid()) {
                throw new IllegalArgumentException(
                    "Invalid value for variable "
                        + alias
                        + "; expected "
                        + field.getType().getSimpleName());
              }
              LogChannel.GENERAL.logBasic(
                  "Invalid value for variable " + alias + "; using its default.");
            }
            break;
          }
        }
        try {
          field.set(target, value);
        } catch (final IllegalAccessException e) {
          throw new IllegalArgumentException("Cannot inject variable field " + field, e);
        }
      }
    }
  }

  static List<String> aliases(final String name) {
    final var dotted =
        WORD_BOUNDARY.matcher(name).replaceAll(".").replace('_', '.').toLowerCase(Locale.ROOT);
    return List.of(name, dotted, dotted.replace('.', '_').toUpperCase(Locale.ROOT));
  }

  private static Object convert(final Field field, final Variable declaration, final String value) {
    final var type = field.getType();
    if (type == String.class) {
      return value;
    }
    final var text = value.trim();
    if (type == long.class || type == Long.class) {
      final var number = Long.parseLong(text);
      checkBounds(declaration, number);
      return number;
    }
    if (type == int.class || type == Integer.class) {
      final var number = Integer.parseInt(text);
      checkBounds(declaration, number);
      return number;
    }
    if (type == boolean.class || type == Boolean.class) {
      return switch (text.toLowerCase(Locale.ROOT)) {
        case "true", "yes", "y", "1" -> true;
        case "false", "no", "n", "0" -> false;
        default -> throw new IllegalArgumentException();
      };
    }
    throw new IllegalArgumentException();
  }

  private static void checkBounds(final Variable declaration, final long value) {
    if (value < declaration.min() || value > declaration.max()) {
      throw new IllegalArgumentException();
    }
  }
}
