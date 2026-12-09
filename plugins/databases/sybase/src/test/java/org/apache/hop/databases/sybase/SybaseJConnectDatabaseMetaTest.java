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

package org.apache.hop.databases.sybase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SybaseJConnectDatabaseMetaTest {

  private SybaseJConnectDatabaseMeta meta;

  @BeforeEach
  void setUp() {
    meta = new SybaseJConnectDatabaseMeta();
    meta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    meta.addDefaultOptions();
  }

  @Test
  void isItsOwnDatabaseType() {
    DatabaseMetaPlugin plugin =
        SybaseJConnectDatabaseMeta.class.getAnnotation(DatabaseMetaPlugin.class);
    assertEquals("SYBASE-JCONNECT", plugin.type());
    assertEquals("Sybase ASE (jConnect)", plugin.typeDescription());
    assertEquals("/database/databases/sybase-jconnect.html", plugin.documentationUrl());
  }

  @Test
  void usesTheJConnectDriverOfJconn4WhenNoneIsInstalled() {
    // Neither jConnect jar is on the test classpath: the class of jconn4.jar is the one reported.
    assertEquals(SybaseJConnectDatabaseMeta.DRIVER_CLASS_JCONN4, meta.getDriverClass());
  }

  @Test
  void buildsAJConnectUrl() {
    assertEquals("jdbc:sybase:Tds:FOO:5000/WIBBLE", meta.getURL("FOO", "5000", "WIBBLE"));
    assertEquals("jdbc:sybase:Tds:FOO:5000", meta.getURL("FOO", "5000", ""));
    assertEquals("jdbc:sybase:Tds:FOO:5000", meta.getURL("FOO", "5000", null));
  }

  @Test
  void passesOptionsTheJConnectWay() {
    assertEquals("?", meta.getExtraOptionIndicator());
    assertEquals("&", meta.getExtraOptionSeparator());
    assertEquals("=", meta.getExtraOptionValueSeparator());
    assertTrue(meta.getExtraOptionsHelpText().startsWith("https://"));
  }

  @Test
  void keepsTheSybaseDialect() {
    SybaseDatabaseMeta jtds = new SybaseDatabaseMeta();
    assertEquals(jtds.getLimitClausePrefix(10), meta.getLimitClausePrefix(10));
    assertEquals(jtds.getDefaultDatabasePort(), meta.getDefaultDatabasePort());
    assertEquals(
        jtds.getFieldDefinition(new ValueMetaString("NAME", 50, 0), null, null, false, true, false),
        meta.getFieldDefinition(
            new ValueMetaString("NAME", 50, 0), null, null, false, true, false));
  }

  @Test
  void offersNoDriverDownload() {
    // jConnect is not on any public Maven repository, and it must never inherit the jTDS download.
    assertNull(meta.getDriverDownload());
  }

  @Test
  void theJtdsTypeIsUnchanged() {
    SybaseDatabaseMeta jtds = new SybaseDatabaseMeta();
    assertEquals("net.sourceforge.jtds.jdbc.Driver", jtds.getDriverClass());
    assertEquals("net.sourceforge.jtds:jtds:1.3.1", jtds.getDriverDownload().toCoordinate(null));
  }
}
