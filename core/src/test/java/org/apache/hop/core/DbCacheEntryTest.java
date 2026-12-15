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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class DbCacheEntryTest {

  private static final String SQL = "SELECT * FROM customer";

  @Test
  void theConnectionNameIgnoresCase() {
    DbCacheEntry entry = new DbCacheEntry("crm", "f", SQL);

    assertTrue(entry.sameDB("CRM"));
    assertFalse(entry.sameDB("other"));
    assertFalse(entry.sameDB(null));
    assertEquals(entry, new DbCacheEntry("CRM", "f", SQL));
    assertEquals(entry.hashCode(), new DbCacheEntry("CRM", "f", SQL).hashCode());
  }

  @Test
  void theSqlIsComparedExactly() {
    assertNotEquals(
        new DbCacheEntry("crm", "f", "SELECT \"Id\" FROM t"),
        new DbCacheEntry("crm", "f", "SELECT \"ID\" FROM t"));
  }

  @Test
  void whereTheConnectionPointsToIsPartOfTheKey() {
    DbCacheEntry entry = new DbCacheEntry("crm", "one", SQL);

    assertNotEquals(entry, new DbCacheEntry("crm", "two", SQL));
    assertNotEquals(entry, new DbCacheEntry("crm", SQL));
  }

  @Test
  void anEntryWithoutValuesCanBeCompared() {
    DbCacheEntry empty = new DbCacheEntry(null, null);

    assertTrue(empty.sameDB(null));
    assertEquals(empty, new DbCacheEntry(null, null));
    assertNotEquals(empty, new DbCacheEntry("crm", SQL));
    assertNotEquals(new Object(), empty);
  }

  @Test
  void aFingerprintKeepsTheSettingsApart() {
    assertEquals(DbCacheEntry.fingerprint("a", "b"), DbCacheEntry.fingerprint("a", "b"));
    assertNotEquals(DbCacheEntry.fingerprint("ab", "c"), DbCacheEntry.fingerprint("a", "bc"));
    assertNotEquals(DbCacheEntry.fingerprint("a", null), DbCacheEntry.fingerprint("a", ""));
    assertNotEquals(DbCacheEntry.fingerprint("a", null), DbCacheEntry.fingerprint("a"));
  }

  @Test
  void anEntryDoesNotShowTheSettings() {
    String fingerprint = DbCacheEntry.fingerprint("jdbc:x://host/db?password=secret");

    assertFalse(fingerprint.contains("secret"));
    assertFalse(new DbCacheEntry("crm", fingerprint, SQL).toString().contains(fingerprint));
  }
}
