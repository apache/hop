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

import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.gui.plugin.GuiPlugin;

/**
 * SAP ASE (Sybase) through SAP's own jConnect JDBC driver instead of jTDS. The SQL dialect is the
 * one of {@link SybaseDatabaseMeta}; only the driver, its URL and its options differ.
 *
 * <p>jConnect is not on any public Maven repository: SAP ships it with the SDK for SAP ASE. Apache
 * Hop can not distribute it, so the user downloads it from SAP and copies the jar into {@code
 * lib/jdbc}.
 */
@DatabaseMetaPlugin(
    type = "SYBASE-JCONNECT",
    typeDescription = "Sybase ASE (jConnect)",
    documentationUrl = "/database/databases/sybase-jconnect.html",
    classLoaderGroup = "sybase-jconnect")
@GuiPlugin(id = "GUI-SybaseJConnectDatabaseMeta")
public class SybaseJConnectDatabaseMeta extends SybaseDatabaseMeta {

  /** The driver class in {@code jconn4.jar}, jConnect 16. */
  public static final String DRIVER_CLASS_JCONN4 = "com.sybase.jdbc4.jdbc.SybDriver";

  /** The driver class in {@code jconn42.jar}, jConnect 20 for Java 8 and later. */
  public static final String DRIVER_CLASS_JCONN42 = "com.sybase.jdbc42.jdbc.SybDriver";

  /**
   * jConnect comes in one jar per Java level, each with its own driver class. Use the newer one
   * when it is installed, else the one of {@code jconn4.jar}, which is what is reported as missing
   * when neither is there.
   */
  @Override
  public String getDriverClass() {
    return isClassAvailable(DRIVER_CLASS_JCONN42) ? DRIVER_CLASS_JCONN42 : DRIVER_CLASS_JCONN4;
  }

  private boolean isClassAvailable(String className) {
    try {
      Class.forName(className, false, getClass().getClassLoader());
      return true;
    } catch (ClassNotFoundException | LinkageError e) {
      return false;
    }
  }

  /**
   * None: jConnect is not on any public Maven repository and Apache Hop can not distribute it. Not
   * inheriting the jTDS download matters, as that would install a driver this type never uses. The
   * user downloads jConnect from SAP and copies the jar into {@code lib/jdbc}.
   */
  @Override
  public DriverDownload getDriverDownload() {
    return null;
  }

  /** {@code jdbc:sybase:Tds:<host>:<port>[/<database>]} */
  @Override
  public String getURL(String hostname, String port, String databaseName) {
    String url = "jdbc:sybase:Tds:" + hostname + ":" + port;
    if (databaseName != null && !databaseName.isBlank()) {
      url += "/" + databaseName;
    }
    return url;
  }

  /** jConnect reads its options from the URL as {@code ?NAME=value&NAME=value}. */
  @Override
  public String getExtraOptionIndicator() {
    return "?";
  }

  @Override
  public String getExtraOptionSeparator() {
    return "&";
  }

  @Override
  public String getExtraOptionsHelpText() {
    return "https://infocenter.sybase.com/help/topic/com.sybase.infocenter.dc39001.1600/doc/html/har1355981355759.html";
  }
}
