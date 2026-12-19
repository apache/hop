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

package org.apache.hop.pipeline.transforms.bigquery;

import com.google.cloud.bigquery.Field;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;

/**
 * The Hop type of each BigQuery column type. From
 * https://cloud.google.com/dataprep/docs/html/BigQuery-Data-Type-Conversions_102563896
 */
public enum BQType {
  STRING(IValueMeta.TYPE_STRING),
  BYTES(IValueMeta.TYPE_BINARY),
  INTEGER(IValueMeta.TYPE_INTEGER),
  INT64(IValueMeta.TYPE_INTEGER),
  FLOAT(IValueMeta.TYPE_NUMBER),
  FLOAT64(IValueMeta.TYPE_NUMBER),
  NUMERIC(IValueMeta.TYPE_BIGNUMBER),
  BIGNUMERIC(IValueMeta.TYPE_BIGNUMBER),
  BOOLEAN(IValueMeta.TYPE_BOOLEAN),
  BOOL(IValueMeta.TYPE_BOOLEAN),
  TIMESTAMP(IValueMeta.TYPE_DATE),
  DATE(IValueMeta.TYPE_DATE),
  TIME(IValueMeta.TYPE_DATE),
  DATETIME(IValueMeta.TYPE_DATE),
  // #5064: BigQuery nested and repeated fields have no native Hop type. Hand them back as
  // JSON strings rather than failing the whole read, which is what valueOf() used to do.
  RECORD(IValueMeta.TYPE_STRING),
  STRUCT(IValueMeta.TYPE_STRING),
  JSON(IValueMeta.TYPE_JSON),
  // No Hop type: handed back as their BigQuery text
  GEOGRAPHY(IValueMeta.TYPE_STRING),
  INTERVAL(IValueMeta.TYPE_STRING),
  RANGE(IValueMeta.TYPE_STRING),
  ;

  private final int hopType;

  BQType(int hopType) {
    this.hopType = hopType;
  }

  /**
   * Gets hopType
   *
   * @return value of hopType
   */
  public int getHopType() {
    return hopType;
  }

  /**
   * The Hop type of a BigQuery column. An {@code ARRAY<FLOAT64>} is a Vector when the Vector value
   * type is installed. Any other REPEATED column is a String with the JSON of its values. A type
   * this enum doesn't know becomes a String.
   */
  public static int hopTypeOf(Field field) {
    if (field.getMode() == Field.Mode.REPEATED) {
      String type = field.getType().name();
      boolean floats = "FLOAT64".equals(type) || "FLOAT".equals(type);
      return floats && !"-".equals(ValueMetaFactory.getValueMetaName(IValueMeta.TYPE_VECTOR))
          ? IValueMeta.TYPE_VECTOR
          : IValueMeta.TYPE_STRING;
    }
    return hopTypeOf(field.getType().name());
  }

  /** The Hop type of a BigQuery type name. A type this enum doesn't know becomes a String. */
  public static int hopTypeOf(String bigQueryType) {
    for (BQType type : values()) {
      if (type.name().equalsIgnoreCase(bigQueryType)) {
        return type.hopType;
      }
    }
    return IValueMeta.TYPE_STRING;
  }
}
