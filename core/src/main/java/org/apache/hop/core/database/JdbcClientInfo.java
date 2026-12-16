/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.core.database;

import java.sql.Connection;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.function.Consumer;

/** Applies JDBC client info to a newly opened connection. */
public final class JdbcClientInfo {
  private JdbcClientInfo() {}

  public static void apply(Connection connection, Properties properties, Consumer<String> warning)
      throws SQLException {
    for (String key : properties.stringPropertyNames()) {
      try {
        setClientInfo(connection, key, properties.getProperty(key));
      } catch (SQLClientInfoException | SQLFeatureNotSupportedException e) {
        // A driver exception can include the configured value. Do not log its message.
        warning.accept(
            "Warning: JDBC driver could not set client info property '"
                + key
                + "' ("
                + e.getClass().getSimpleName()
                + "); continuing with the connection.");
      }
    }
  }

  // Connection declares SQLClientInfoException, but driver wrappers can throw other SQLExceptions.
  private static void setClientInfo(Connection connection, String key, String value)
      throws SQLException {
    connection.setClientInfo(key, value);
  }
}
