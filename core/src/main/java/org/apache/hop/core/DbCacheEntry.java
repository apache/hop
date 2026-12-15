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

package org.apache.hop.core;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * This class represents a single entry in a database cache: the name of a connection, what that
 * connection resolves to, and the SQL that was run on it.
 *
 * <p>The name alone does not identify a database. Two projects can each have a connection called
 * "crm", and one connection can point somewhere else as soon as a variable changes.
 *
 * <p>What the connection resolves to is only kept as a {@link #fingerprint(String...)}: a JDBC URL
 * can hold a password or a token. Keep it that way, and do not add a getter or a toString() for it.
 */
public class DbCacheEntry {
  private final String dbname;
  private final String connectionFingerprint;
  private final String sql;

  /**
   * An entry which says nothing about where the connection points to. It never equals an entry that
   * does.
   *
   * @param dbname the name of the connection
   * @param sql the SQL
   */
  public DbCacheEntry(String dbname, String sql) {
    this(dbname, null, sql);
  }

  /**
   * @param dbname the name of the connection
   * @param connectionFingerprint the {@link #fingerprint(String...)} of the resolved settings of
   *     the connection
   * @param sql the SQL
   */
  public DbCacheEntry(String dbname, String connectionFingerprint, String sql) {
    this.dbname = dbname;
    this.connectionFingerprint = connectionFingerprint;
    this.sql = sql;
  }

  /**
   * Reduce the settings of a connection to a digest, so they can be compared without being kept.
   *
   * @param settings the resolved settings, in a fixed order. Null and empty are different values.
   * @return the digest of the settings
   */
  public static String fingerprint(String... settings) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (String setting : settings) {
        // The length goes in front, so "ab" + "c" is not the same as "a" + "bc".
        byte[] bytes = setting == null ? null : setting.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(4).putInt(bytes == null ? -1 : bytes.length).array());
        if (bytes != null) {
          digest.update(bytes);
        }
      }
      return HexFormat.of().formatHex(digest.digest());
    } catch (NoSuchAlgorithmException e) {
      throw new HopRuntimeException("SHA-256 is not available", e);
    }
  }

  /**
   * @param otherDb the name of a connection
   * @return true when this entry belongs to a connection with that name, wherever it points to
   */
  public boolean sameDB(String otherDb) {
    return dbname == null ? otherDb == null : dbname.equalsIgnoreCase(otherDb);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        dbname == null ? null : dbname.toLowerCase(Locale.ROOT), connectionFingerprint, sql);
  }

  /** The SQL is compared exactly: {@code SELECT "Id"} and {@code SELECT "ID"} can both exist. */
  @Override
  public boolean equals(Object o) {
    return o instanceof DbCacheEntry other
        && sameDB(other.dbname)
        && Objects.equals(connectionFingerprint, other.connectionFingerprint)
        && Objects.equals(sql, other.sql);
  }
}
