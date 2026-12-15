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

import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.gui.plugin.GuiPlugin;

/**
 * Contains KingbaseES V9 specific information for the PostgreSQL compatibility mode.
 *
 * <p>KingbaseES V8R6 and V9 are accessed with the {@code com.kingbase8.Driver} driver and the
 * {@code jdbc:kingbase8://} URL. The SQL dialect is the one of {@link KingbaseESDatabaseMeta},
 * which targets the previous {@code com.kingbase.Driver} / {@code jdbc:kingbase://} driver.
 *
 * <p>A KingbaseES database is created in either PostgreSQL or Oracle compatibility mode. This class
 * covers the PostgreSQL mode; see {@link KingbaseES9OracleDatabaseMeta} for the Oracle mode.
 */
@DatabaseMetaPlugin(
    type = "KINGBASEES9",
    typeDescription = "KingbaseES V9 (PostgreSQL mode)",
    documentationUrl = "/database/databases/kingbasees9.html",
    classLoaderGroup = "kingbasees-db")
@GuiPlugin(id = "GUI-KingbaseES9DatabaseMeta")
public class KingbaseES9DatabaseMeta extends KingbaseESDatabaseMeta {

  @Override
  public String getDriverClass() {
    return "com.kingbase8.Driver";
  }

  @Override
  public DriverDownload getDriverDownload() {
    return DriverDownload.builder()
        .mavenCoordinate("cn.com.kingbase:kingbase8")
        .defaultVersion("9.0.1")
        .licenseCategory("A")
        .licenseName("Apache-2.0")
        .licenseUrl("https://www.apache.org/licenses/LICENSE-2.0.txt")
        .vendor("Kingbase")
        .vendorUrl("https://www.kingbase.com.cn/")
        .build();
  }

  @Override
  public String getURL(String hostname, String port, String databaseName) {
    return "jdbc:kingbase8://" + hostname + ":" + port + "/" + databaseName;
  }
}
