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

import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** The names of the fields every vector store type stores, and the rules for metadata names. */
public final class VectorStoreFields {
  /** The ID of a record as Hop knows it, also where a store only accepts UUIDs as its own ID. */
  public static final String RECORD_ID = "record_id";

  public static final String DOCUMENT_ID = "document_id";
  public static final String CHUNK_INDEX = "chunk_index";
  public static final String CONTENT = "content";

  /**
   * Names a metadata field can't have: the fields above, and the names stores use for the ID and
   * the vector.
   */
  private static final Set<String> RESERVED =
      Set.of(RECORD_ID, DOCUMENT_ID, CHUNK_INDEX, CONTENT, "id", "_id", "embedding", "vector");

  /** Letters, digits and underscores, not starting with a digit: valid on every store. */
  private static final Pattern VALID_NAME = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

  private VectorStoreFields() {}

  /** The name of a metadata field as it is stored: trimmed and in lower case. */
  public static String normalizeName(String name) {
    return name == null ? null : name.trim().toLowerCase(Locale.ROOT);
  }

  public static boolean isReserved(String name) {
    return RESERVED.contains(normalizeName(name));
  }

  /** True for a name every vector store type accepts, once normalized. */
  public static boolean isValidName(String name) {
    String normalized = normalizeName(name);
    return normalized != null && VALID_NAME.matcher(normalized).matches();
  }

  /** True for the fields a search can filter on: the document ID, chunk index and metadata. */
  public static boolean isFilterable(String name) {
    String normalized = normalizeName(name);
    return DOCUMENT_ID.equals(normalized)
        || CHUNK_INDEX.equals(normalized)
        || (isValidName(normalized) && !isReserved(normalized));
  }
}
