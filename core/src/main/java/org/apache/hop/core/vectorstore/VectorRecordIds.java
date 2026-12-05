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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

/** The IDs of records: from a document ID and chunk index, and as a UUID. */
public final class VectorRecordIds {

  /**
   * The namespace of the name-based UUIDs of record IDs. Never change it: stored records would no
   * longer be replaced by a new load of the same document, but duplicated.
   */
  public static final UUID NAMESPACE = UUID.fromString("0816b8bf-0264-43f5-96f6-1ed4741102c8");

  private VectorRecordIds() {}

  /** The ID of a chunk of a document: {@code documentId_chunkIndex}. */
  public static String of(String documentId, long chunkIndex) {
    return documentId + "_" + chunkIndex;
  }

  /**
   * The record ID as a UUID, for stores that only accept UUIDs. A UUID stays what it is. Any other
   * ID gets a name-based UUID (version 5, SHA-1) in {@link #NAMESPACE}, the same every time.
   */
  public static UUID toUuid(String id) {
    UUID uuid = parseUuid(id);
    return uuid != null ? uuid : nameUuid(id);
  }

  /** The UUID in canonical form, or null when the text is something else. */
  static UUID parseUuid(String id) {
    if (id == null || id.length() != 36) {
      return null;
    }
    try {
      UUID uuid = UUID.fromString(id);
      return uuid.toString().equalsIgnoreCase(id) ? uuid : null;
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /** A version 5 UUID of the name in {@link #NAMESPACE}, as in RFC 9562. */
  // Safe: RFC 9562 prescribes SHA-1 for a version 5 UUID; the hash gives a stable record id and
  // protects nothing
  @SuppressWarnings("java:S4790")
  static UUID nameUuid(String name) {
    MessageDigest sha1;
    try {
      sha1 = MessageDigest.getInstance("SHA-1");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-1 is not available", e);
    }
    ByteBuffer namespace = ByteBuffer.allocate(16);
    namespace.putLong(NAMESPACE.getMostSignificantBits());
    namespace.putLong(NAMESPACE.getLeastSignificantBits());
    sha1.update(namespace.array());
    byte[] hash = sha1.digest(String.valueOf(name).getBytes(StandardCharsets.UTF_8));
    hash[6] = (byte) ((hash[6] & 0x0f) | 0x50); // version 5
    hash[8] = (byte) ((hash[8] & 0x3f) | 0x80); // IETF variant
    ByteBuffer bytes = ByteBuffer.wrap(hash, 0, 16);
    return new UUID(bytes.getLong(), bytes.getLong());
  }
}
