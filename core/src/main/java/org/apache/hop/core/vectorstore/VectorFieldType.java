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

import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/**
 * The type of a metadata field in a vector store. Values are stored as a String, a Long, a Double
 * or a Boolean. Other Hop types are stored as their String.
 */
public enum VectorFieldType implements IEnumHasCodeAndDescription {
  STRING(IValueMeta.TYPE_STRING),
  INTEGER(IValueMeta.TYPE_INTEGER),
  NUMBER(IValueMeta.TYPE_NUMBER),
  BOOLEAN(IValueMeta.TYPE_BOOLEAN);

  private static final Class<?> PKG = VectorFieldType.class;

  private final int hopType;

  VectorFieldType(int hopType) {
    this.hopType = hopType;
  }

  /** The Hop value type that holds values of this type. */
  public int getHopType() {
    return hopType;
  }

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(PKG, "VectorFieldType." + name());
  }

  /** The type with this code, STRING when it is empty or unknown. */
  public static VectorFieldType lookupCode(String code) {
    for (VectorFieldType type : values()) {
      if (type.name().equalsIgnoreCase(code)) {
        return type;
      }
    }
    return STRING;
  }

  /** The type a Hop field is stored as. */
  public static VectorFieldType of(IValueMeta valueMeta) {
    if (valueMeta == null) {
      return STRING;
    }
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_INTEGER -> INTEGER;
      case IValueMeta.TYPE_NUMBER, IValueMeta.TYPE_BIGNUMBER -> NUMBER;
      case IValueMeta.TYPE_BOOLEAN -> BOOLEAN;
      default -> STRING;
    };
  }

  /** The value of a Hop field as it is stored: a String, a Long, a Double or a Boolean, or null. */
  public Object toStoredValue(IValueMeta valueMeta, Object value) throws HopValueException {
    if (value == null || valueMeta.isNull(value)) {
      return null;
    }
    return switch (this) {
      case INTEGER -> valueMeta.getInteger(value);
      case NUMBER -> valueMeta.getNumber(value);
      case BOOLEAN -> valueMeta.getBoolean(value);
      default -> valueMeta.getString(value);
    };
  }

  /**
   * A stored value read back from a vector store, as a String, a Long, a Double or a Boolean. Some
   * stores return the numbers of a JSON document with another Java type, or every value as text.
   */
  public Object fromStoredValue(Object value) throws HopValueException {
    if (value == null) {
      return null;
    }
    try {
      return switch (this) {
        case INTEGER ->
            value instanceof Number number
                ? Long.valueOf(number.longValue())
                : Long.valueOf(Long.parseLong(value.toString().trim()));
        case NUMBER ->
            value instanceof Number number
                ? Double.valueOf(number.doubleValue())
                : Double.valueOf(Double.parseDouble(value.toString().trim()));
        case BOOLEAN -> value instanceof Boolean bool ? bool : isTrue(value.toString());
        default -> value.toString();
      };
    } catch (NumberFormatException e) {
      throw new HopValueException("Unable to read '" + value + "' as " + name(), e);
    }
  }

  /** true, Y, yes and 1 are true, in any case: stores that keep text hold either. */
  private static boolean isTrue(String text) {
    String trimmed = text.trim();
    return "true".equalsIgnoreCase(trimmed)
        || "y".equalsIgnoreCase(trimmed)
        || "yes".equalsIgnoreCase(trimmed)
        || "1".equals(trimmed);
  }

  /** The text a value of this type is stored as in stores that keep every field as text. */
  public static String toText(Object storedValue) {
    return storedValue == null ? null : storedValue.toString();
  }
}
