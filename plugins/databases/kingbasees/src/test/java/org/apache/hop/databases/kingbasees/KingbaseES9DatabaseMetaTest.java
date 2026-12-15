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

package org.apache.hop.databases.kingbasees;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DriverDownload;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The dialect is inherited and covered by {@link KingbaseESDatabaseMetaTest}. */
class KingbaseES9DatabaseMetaTest {

  private KingbaseES9DatabaseMeta nativeMeta;

  @BeforeEach
  void setupBefore() {
    nativeMeta = new KingbaseES9DatabaseMeta();
    nativeMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
  }

  @Test
  void testConnectionSettings() {
    assertArrayEquals(new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE}, nativeMeta.getAccessTypeList());
    assertEquals(54321, nativeMeta.getDefaultDatabasePort());
    assertEquals("com.kingbase8.Driver", nativeMeta.getDriverClass());
    assertEquals("jdbc:kingbase8://FOO:BAR/WIBBLE", nativeMeta.getURL("FOO", "BAR", "WIBBLE"));
  }

  @Test
  void testDriverDownloadIsSharedByBothModes() {
    DriverDownload download = nativeMeta.getDriverDownload();
    assertEquals("cn.com.kingbase:kingbase8", download.getMavenCoordinate());
    assertFalse(download.isRestricted());
    assertEquals(
        download.getMavenCoordinate(),
        new KingbaseES9OracleDatabaseMeta().getDriverDownload().getMavenCoordinate());
    // The driver of the older type is not published, so it must not offer this one.
    assertNull(new KingbaseESDatabaseMeta().getDriverDownload());
  }
}
