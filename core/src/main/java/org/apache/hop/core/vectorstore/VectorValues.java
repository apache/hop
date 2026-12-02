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

package org.apache.hop.core.vectorstore;

import java.util.List;

/**
 * Reads embeddings out of Hop rows: a field of the Vector value type (a {@code float[]}), a {@code
 * double[]}, a list of numbers or a JSON array of numbers in a String.
 */
public final class VectorValues {

  private VectorValues() {}

  /**
   * True when a value carries no vector to store or search with.
   *
   * @param value the raw row value
   * @return true for null, an empty array or list, or blank text
   */
  public static boolean isEmpty(Object value) {
    if (value == null) {
      return true;
    }
    if (value instanceof float[] vector) {
      return vector.length == 0;
    }
    if (value instanceof double[] vector) {
      return vector.length == 0;
    }
    if (value instanceof List<?> list) {
      return list.isEmpty();
    }
    String text = value instanceof byte[] bytes ? new String(bytes) : String.valueOf(value);
    String trimmed = text.trim();
    return trimmed.isEmpty() || trimmed.replaceAll("\\s", "").equals("[]");
  }

  /**
   * The vector of a raw row value.
   *
   * @throws IllegalArgumentException when the value is not a vector, or holds a number that is not
   *     finite
   */
  public static float[] toFloats(Object value) {
    if (value == null) {
      return new float[0];
    }
    float[] vector;
    if (value instanceof float[] floats) {
      vector = floats;
    } else if (value instanceof double[] doubles) {
      vector = new float[doubles.length];
      for (int i = 0; i < doubles.length; i++) {
        vector[i] = (float) doubles[i];
      }
    } else if (value instanceof List<?> list) {
      vector = new float[list.size()];
      for (int i = 0; i < vector.length; i++) {
        Object element = list.get(i);
        if (!(element instanceof Number number)) {
          throw new IllegalArgumentException(
              "Vector element " + i + " is not a number: " + element);
        }
        vector[i] = number.floatValue();
      }
    } else {
      vector = parse(value instanceof byte[] bytes ? new String(bytes) : String.valueOf(value));
    }
    checkFinite(vector);
    return vector;
  }

  /**
   * Parse a JSON array of numbers, for example {@code [0.1, 0.2, 0.3]}.
   *
   * @throws IllegalArgumentException when the text is not such an array
   */
  public static float[] parse(String json) {
    if (json == null || json.isBlank()) {
      return new float[0];
    }
    String trimmed = json.trim();
    if (!trimmed.startsWith("[") || !trimmed.endsWith("]")) {
      throw new IllegalArgumentException(
          "A vector must be a JSON array of numbers: " + abbreviate(json));
    }
    String inner = trimmed.substring(1, trimmed.length() - 1).trim();
    if (inner.isEmpty()) {
      return new float[0];
    }
    String[] parts = inner.split(",");
    float[] vector = new float[parts.length];
    for (int i = 0; i < parts.length; i++) {
      try {
        vector[i] = Float.parseFloat(parts[i].trim());
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException(
            "Vector element " + i + " is not a number: " + abbreviate(parts[i].trim()), e);
      }
    }
    return vector;
  }

  /** The vector as a JSON array of numbers. */
  public static String toJson(float[] vector) {
    if (vector == null || vector.length == 0) {
      return "[]";
    }
    StringBuilder json = new StringBuilder(vector.length * 10);
    json.append('[');
    for (int i = 0; i < vector.length; i++) {
      if (i > 0) {
        json.append(',');
      }
      json.append(vector[i]);
    }
    json.append(']');
    return json.toString();
  }

  private static void checkFinite(float[] vector) {
    for (int i = 0; i < vector.length; i++) {
      if (!Float.isFinite(vector[i])) {
        throw new IllegalArgumentException(
            "Vector element " + i + " is not a finite number: " + vector[i]);
      }
    }
  }

  private static String abbreviate(String text) {
    return text.length() > 80 ? text.substring(0, 77) + "..." : text;
  }
}
