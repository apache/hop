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
import java.sql.ResultSet;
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
   * Whether DuckDB has an extension without downloading it: built into the driver, or already in
   * the extension folder. INSTALL downloads even an extension that is built in.
   */
  static final String INSTALLED_SQL =
      "SELECT installed FROM duckdb_extensions() WHERE extension_name = ?";

  /** The statement that sets the extension folder, or null to keep DuckDB's default. */
  static String folderStatement(String directory) {
    return StringUtils.isBlank(directory)
        ? null
        : "SET extension_directory = " + quote(directory.trim());
  }

  /** The names of the extensions to load, in their order. */
  static List<String> extensionNames(String extensions) throws HopDatabaseException {
    List<String> names = new ArrayList<>();
    for (String extension : StringUtils.defaultString(extensions).split(",")) {
      String name = extension.trim();
      if (name.isEmpty()) {
        continue;
      }
      if (!EXTENSION_NAME.matcher(name).matches()) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "DuckDbSessionSetup.Error.ExtensionName", name));
      }
      names.add(name);
    }
    return names;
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
    String folder = folderStatement(variables.resolve(dialect.getExtensionDirectory()));
    List<String> extensions = extensionNames(variables.resolve(dialect.getExtensions()));
    List<Secret> secrets = secrets(dialect, variables, metadataProvider);

    if (folder != null) {
      execute(connection, folder, log);
    }
    // The folder is set first: whether an extension is installed depends on it.
    for (String extension : extensions) {
      if (!isInstalled(connection, extension)) {
        execute(connection, "INSTALL " + extension, log);
      }
      execute(connection, "LOAD " + extension, log);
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

  /**
   * Asks DuckDB instead of trying LOAD first: on a connection without auto-commit a failed
   * statement aborts the transaction, and the INSTALL after it would fail as well.
   */
  private static boolean isInstalled(Connection connection, String extension)
      throws HopDatabaseException {
    try (PreparedStatement statement = connection.prepareStatement(INSTALLED_SQL)) {
      statement.setString(1, extension);
      try (ResultSet resultSet = statement.executeQuery()) {
        return resultSet.next() && resultSet.getBoolean(1);
      }
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(
              PKG,
              "DuckDbSessionSetup.Error.Statement",
              "LOAD " + extension,
              StringUtils.substringBefore(e.getMessage(), "\n")));
    }
  }

  /** Runs a statement of the extension setup, which shows as itself in an error. */
  private static void execute(Connection connection, String sql, ILogChannel log)
      throws HopDatabaseException {
    execute(connection, sql, List.of(), sql);
    if (log != null && log.isDetailed()) {
      log.logDetailed("DuckDB: " + sql);
    }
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
