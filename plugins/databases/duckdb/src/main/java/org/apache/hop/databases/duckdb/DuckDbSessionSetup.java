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

package org.apache.hop.databases.duckdb;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.HopMetadataUtil;

/**
 * Prepares a new DuckDB connection: where extensions are kept, which ones to load, and the secrets
 * of the cloud storage connections DuckDB should read from.
 */
public final class DuckDbSessionSetup {
  private static final Class<?> PKG = DuckDbSessionSetup.class;

  /** Extension names are plain identifiers; anything else would end up in the SQL as is. */
  private static final Pattern EXTENSION_NAME = Pattern.compile("[A-Za-z0-9_]+");

  private DuckDbSessionSetup() {
    // Utility class.
  }

  /** Whether the connection asks for anything to be prepared at all. */
  static boolean isNeeded(DuckDBDatabaseMeta dialect) {
    return StringUtils.isNotBlank(dialect.getExtensionDirectory())
        || StringUtils.isNotBlank(dialect.getExtensions())
        || StringUtils.isNotBlank(dialect.getStorageConnections());
  }

  /**
   * The statements that set the extension folder and install and load the extensions. INSTALL does
   * nothing for an extension that is already in the folder or built into the driver, so this works
   * offline once the folder holds them.
   */
  static List<String> extensionStatements(String directory, String extensions)
      throws HopDatabaseException {
    List<String> statements = new ArrayList<>();
    if (StringUtils.isNotBlank(directory)) {
      statements.add("SET extension_directory = " + quote(directory.trim()));
    }
    for (String extension : StringUtils.defaultString(extensions).split(",")) {
      String name = extension.trim();
      if (name.isEmpty()) {
        continue;
      }
      if (!EXTENSION_NAME.matcher(name).matches()) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "DuckDbSessionSetup.Error.ExtensionName", name));
      }
      statements.add("INSTALL " + name);
      statements.add("LOAD " + name);
    }
    return statements;
  }

  /** Prepares the connection, with the metadata of the execution it belongs to. */
  static void apply(
      DuckDBDatabaseMeta dialect, Connection connection, IVariables variables, ILogChannel log)
      throws HopDatabaseException {
    if (!isNeeded(dialect)) {
      return;
    }
    apply(
        dialect,
        connection,
        variables,
        log,
        StringUtils.isBlank(dialect.getStorageConnections()) ? null : metadataProvider(variables));
  }

  /**
   * Where to find the storage connections. A pipeline sent to a Hop Server brings its own metadata,
   * which is not that of the project the server runs.
   */
  static IHopMetadataProvider metadataProvider(IVariables variables) {
    IHopMetadataProvider provider = variables.findExecutionMetadataProvider();
    if (provider == null) {
      provider = HopMetadataInstance.getMetadataProvider();
    }
    return provider != null ? provider : HopMetadataUtil.getStandardHopMetadataProvider(variables);
  }

  static void apply(
      DuckDBDatabaseMeta dialect,
      Connection connection,
      IVariables variables,
      ILogChannel log,
      IHopMetadataProvider metadataProvider)
      throws HopDatabaseException {
    List<String> extensions =
        extensionStatements(
            variables.resolve(dialect.getExtensionDirectory()),
            variables.resolve(dialect.getExtensions()));
    List<Secret> secrets = secrets(dialect, variables, metadataProvider);

    for (String statement : extensions) {
      execute(connection, statement, List.of(), statement);
      if (log != null && log.isDetailed()) {
        log.logDetailed("DuckDB: " + statement);
      }
    }
    for (Secret secret : secrets) {
      execute(
          connection,
          secret.statement().sql(),
          secret.statement().values(),
          "secret for '" + secret.connection() + "'");
      if (log != null && log.isDetailed()) {
        log.logDetailed(
            "DuckDB: created a secret from " + secret.type() + " '" + secret.connection() + "'");
      }
    }
  }

  /** The statement that makes a secret, and the storage connection it is made from. */
  private record Secret(String connection, String type, DuckDbSecrets.SecretStatement statement) {}

  private static List<Secret> secrets(
      DuckDBDatabaseMeta dialect, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopDatabaseException {
    List<Secret> secrets = new ArrayList<>();
    for (DuckDbSecrets.StorageConnection storage :
        DuckDbSecrets.parse(variables.resolve(dialect.getStorageConnections()))) {
      DuckDbSecrets.StoredConnection stored;
      try {
        stored = DuckDbSecrets.find(metadataProvider, storage.name());
      } catch (HopException e) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "DuckDbSessionSetup.Error.LoadConnection", storage.name()),
            e);
      }
      if (stored == null) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "DuckDbSessionSetup.Error.NoConnection", storage.name()));
      }
      secrets.add(
          new Secret(
              storage.name(),
              stored.type(),
              DuckDbSecrets.createSecret(storage.name(), stored, storage.scope(), variables)));
    }
    return secrets;
  }

  /** A string literal: DuckDB doubles a quote inside one, and knows no other escape. */
  private static String quote(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  /** Runs one statement. Of a DuckDB error only the first line says what is wrong. */
  private static void execute(
      Connection connection, String sql, List<String> values, String description)
      throws HopDatabaseException {
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      for (int i = 0; i < values.size(); i++) {
        statement.setString(i + 1, values.get(i));
      }
      statement.execute();
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(
              PKG,
              "DuckDbSessionSetup.Error.Statement",
              description,
              StringUtils.substringBefore(e.getMessage(), "\n")));
    }
  }
}
