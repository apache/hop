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

package org.apache.hop.beam.core.fn;

import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;

/**
 * The key fields of a transform or a partitioner, and their values in a row as one text. Beam
 * compares the keys it groups on by their encoded bytes, so the text is equal where Hop compares
 * the values as equal: a null and, unless empty strings differ from null, an empty string give the
 * same text, as do 1.0 and 1.00, and text fields compared without case in any case.
 */
public class RowKey implements Serializable {
  @Serial private static final long serialVersionUID = 1L;

  private final ArrayList<String> fields;
  private final ArrayList<String> caseInsensitiveFields;

  private transient IRowMeta rowMeta;
  private transient int[] keyIndexes;
  private transient boolean[] ignoreCase;

  /**
   * @param fields the fields that make the key; none gives every row the same key
   * @param caseInsensitiveFields the key fields that are compared without case
   */
  public RowKey(List<String> fields, List<String> caseInsensitiveFields) {
    this.fields = new ArrayList<>(fields);
    this.caseInsensitiveFields = new ArrayList<>(caseInsensitiveFields);
  }

  /** Finds the key fields in the rows. Call it once on a worker, before {@link #text}. */
  public void init(IRowMeta rowMeta) throws HopException {
    this.rowMeta = rowMeta;
    keyIndexes = new int[fields.size()];
    ignoreCase = new boolean[fields.size()];
    for (int i = 0; i < keyIndexes.length; i++) {
      keyIndexes[i] = rowMeta.indexOfValue(fields.get(i));
      if (keyIndexes[i] < 0) {
        throw new HopException("Unable to find key field '" + fields.get(i) + "' in " + rowMeta);
      }
      ignoreCase[i] =
          caseInsensitiveFields.contains(fields.get(i))
              || rowMeta.getValueMeta(keyIndexes[i]).isCaseInsensitive();
    }
  }

  /**
   * The values of the key fields as one text, equal for rows the transform compares as equal: each
   * value with its length in front, so that no two keys run together.
   */
  public String text(Object[] row) throws HopValueException {
    StringBuilder key = new StringBuilder();
    for (int i = 0; i < keyIndexes.length; i++) {
      IValueMeta valueMeta = rowMeta.getValueMeta(keyIndexes[i]);
      Object value = row[keyIndexes[i]];
      String text = valueMeta.isNull(value) ? null : keyText(valueMeta.getNativeDataType(value));
      if (text == null) {
        key.append('-');
      } else {
        if (ignoreCase[i]) {
          text = text.toUpperCase(Locale.ROOT).toLowerCase(Locale.ROOT);
        }
        key.append(text.length()).append(':').append(text);
      }
    }
    return key.toString();
  }

  private static String keyText(Object value) {
    return switch (value) {
      case null -> null;
      case BigDecimal number -> number.stripTrailingZeros().toPlainString();
      case byte[] bytes -> Base64.getEncoder().encodeToString(bytes);
      case java.sql.Timestamp timestamp -> timestamp.toInstant().toString();
      case Date date -> Long.toString(date.getTime());
      default -> value.toString();
    };
  }
}
