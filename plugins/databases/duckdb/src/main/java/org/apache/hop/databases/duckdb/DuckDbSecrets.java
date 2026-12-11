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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.json.simple.JSONObject;

/**
 * DuckDB secrets made from Hop's own cloud storage connections, so the credentials that Hop uses to
 * read {@code s3://} or {@code az://} files are the ones DuckDB uses for the same files, without
 * being typed into SQL.
 *
 * <p>The connection types live in other plugins (AWS, MinIO, Azure), which this plugin does not
 * depend on. A connection is therefore found by its metadata type key, and read in the form it is
 * stored in: the property names of that JSON are what every project already has on disk, so they do
 * not change under us. A type whose plugin is not installed is skipped.
 *
 * <p>The credentials are parameters of the statement and not part of its text, which DuckDB writes
 * to its query log when that is on and repeats in its parser errors.
 */
public final class DuckDbSecrets {
  private static final Class<?> PKG = DuckDbSecrets.class;

  /** Amazon S3 and S3 compatible storage, from the AWS plugin. */
  public static final String S3_CONNECTION = "s3-connection";

  /** MinIO, from the MinIO plugin. DuckDB reads it as S3 with path style URLs. */
  public static final String MINIO_CONNECTION = "minio-connection";

  /** Azure storage accounts, from the Azure plugin. */
  public static final String AZURE_CONNECTION = "azure-connection";

  /** Google Cloud Storage, which DuckDB cannot use with a service account key. */
  public static final String GOOGLE_STORAGE_CONNECTION = "google-storage-connection";

  /** The order connection types are searched in when one name is used by several. */
  static final List<String> CONNECTION_TYPES =
      List.of(S3_CONNECTION, MINIO_CONNECTION, AZURE_CONNECTION, GOOGLE_STORAGE_CONNECTION);

  private DuckDbSecrets() {
    // Utility class.
  }

  /** A storage connection to make a secret of, and the URL prefix it is for, if any. */
  public record StorageConnection(String name, String scope) {}

  /** A stored connection: its metadata type key and its properties as they are stored. */
  public record StoredConnection(String type, Map<String, Object> properties) {}

  /** The statement that makes a secret, with a question mark for each of the values. */
  public record SecretStatement(String sql, List<String> values) {}

  /**
   * Reads the storage connections setting: names separated by commas, each optionally followed by
   * {@code =} and the URL prefix the secret is for, like {@code archive=s3://archive-bucket}.
   *
   * @param value the resolved setting
   * @return the connections, in order, without empty entries
   */
  public static List<StorageConnection> parse(String value) {
    List<StorageConnection> connections = new ArrayList<>();
    if (StringUtils.isBlank(value)) {
      return connections;
    }
    for (String entry : value.split(",")) {
      String name = entry.trim();
      String scope = null;
      int equals = name.indexOf('=');
      if (equals >= 0) {
        scope = StringUtils.trimToNull(name.substring(equals + 1));
        name = name.substring(0, equals).trim();
      }
      if (!name.isEmpty()) {
        connections.add(new StorageConnection(name, scope));
      }
    }
    return connections;
  }

  /**
   * Finds a storage connection by name among the connection types that are installed.
   *
   * @return the connection, or null when there is no storage connection with that name
   */
  public static StoredConnection find(IHopMetadataProvider metadataProvider, String name)
      throws HopException {
    PluginRegistry registry = PluginRegistry.getInstance();
    for (String type : CONNECTION_TYPES) {
      if (registry.findPluginWithId(MetadataPluginType.class, type) == null) {
        continue;
      }
      Class<IHopMetadata> metadataClass = metadataProvider.getMetadataClassForKey(type);
      IHopMetadataSerializer<IHopMetadata> serializer =
          metadataProvider.getSerializer(metadataClass);
      if (!serializer.exists(name)) {
        continue;
      }
      IHopMetadata connection = serializer.load(name);
      JSONObject json =
          new JsonMetadataParser<>(metadataClass, metadataProvider).getJsonObject(connection);
      Map<String, Object> properties = new LinkedHashMap<>();
      for (Object key : json.keySet()) {
        properties.put(String.valueOf(key), json.get(key));
      }
      return new StoredConnection(type, properties);
    }
    return null;
  }

  /**
   * The statement that creates the DuckDB secret for a stored connection. The secret has the name
   * of the Hop connection and belongs to the DuckDB connection that makes it: other connections to
   * the same database, like those of another project, cannot see or use it. It is never written to
   * disk.
   *
   * @param name the name of the Hop connection
   * @param stored the stored connection
   * @param scope the URL prefix the secret is for, or null for all URLs of its type
   * @param variables to resolve the connection's values with
   */
  public static SecretStatement createSecret(
      String name, StoredConnection stored, String scope, IVariables variables)
      throws HopDatabaseException {
    Values values = new Values(stored.properties(), variables);
    Parameters parameters =
        switch (stored.type()) {
          case S3_CONNECTION -> s3(name, values);
          case MINIO_CONNECTION -> minio(values);
          case AZURE_CONNECTION -> azure(name, values);
          case GOOGLE_STORAGE_CONNECTION ->
              throw new HopDatabaseException(
                  BaseMessages.getString(PKG, "DuckDbSecrets.Error.GoogleStorage", name));
          default ->
              throw new HopDatabaseException(
                  BaseMessages.getString(
                      PKG, "DuckDbSecrets.Error.UnknownType", name, stored.type()));
        };
    if (StringUtils.isNotBlank(scope)) {
      parameters.value("SCOPE", variables.resolve(scope));
    }
    return new SecretStatement(
        "CREATE OR REPLACE SECRET \""
            + name.replace("\"", "\"\"")
            + "\" IN connection ("
            + String.join(", ", parameters.clauses)
            + ")",
        List.copyOf(parameters.values));
  }

  /** An S3 connection of the AWS plugin, with the credentials Hop itself uses for it. */
  private static Parameters s3(String name, Values values) throws HopDatabaseException {
    Parameters parameters = new Parameters();
    parameters.keyword("TYPE", "s3");
    switch (s3Authentication(values)) {
      case "ACCESS_KEYS" -> {
        parameters.value("KEY_ID", values.text("accessKey"));
        parameters.value("SECRET", values.secret("secretKey"));
        parameters.value("SESSION_TOKEN", values.secret("sessionToken"));
      }
      case "CREDENTIALS_FILE" -> {
        // DuckDB cannot be pointed at a file: it would use another identity than Hop does.
        if (values.text("credentialsFile") != null) {
          throw new HopDatabaseException(
              BaseMessages.getString(PKG, "DuckDbSecrets.Error.S3CredentialsFile", name));
        }
        credentialChain(parameters, values);
      }
      case "ANONYMOUS" -> {
        // A secret without credentials reads public buckets.
      }
      default -> credentialChain(parameters, values);
    }
    parameters.value("REGION", values.text("region"));
    endpoint(parameters, values.text("endpoint"), null);
    if (values.flag("pathStyleAccess")) {
      parameters.value("URL_STYLE", "path");
    }
    return parameters;
  }

  /** The authentication of an S3 connection. Without one, Hop goes by the values that are set. */
  private static String s3Authentication(Values values) {
    String authentication = values.text("authenticationType");
    if (authentication != null) {
      return authentication;
    }
    if (values.text("accessKey") != null || values.text("secretKey") != null) {
      return "ACCESS_KEYS";
    }
    return values.text("credentialsFile") != null ? "CREDENTIALS_FILE" : "DEFAULT";
  }

  /**
   * The AWS credential chain, or only the profile when there is one. This leaves out DuckDB's CHAIN
   * 'config', which does not find a profile that is only in the credentials file.
   */
  private static void credentialChain(Parameters parameters, Values values) {
    parameters.keyword("PROVIDER", "credential_chain");
    parameters.value("PROFILE", values.text("profileName"));
  }

  /** A MinIO connection: S3 with path style URLs on the server's own endpoint. */
  private static Parameters minio(Values values) {
    Parameters parameters = new Parameters();
    parameters.keyword("TYPE", "s3");
    parameters.value("KEY_ID", values.text("accessKey"));
    parameters.value("SECRET", values.secret("secretKey"));
    parameters.value("REGION", values.text("region"));
    String hostname = values.text("endPointHostname");
    String port = values.text("endPointPort");
    if (StringUtils.isNotBlank(hostname)
        && StringUtils.isNotBlank(port)
        && !hostname.contains(":")) {
      hostname = hostname + ":" + port;
    }
    endpoint(parameters, hostname, values.flag("endPointSecure"));
    parameters.value("URL_STYLE", "path");
    return parameters;
  }

  /** An Azure storage account, by key, by shared access signature or by the Azure login. */
  private static Parameters azure(String name, Values values) throws HopDatabaseException {
    Parameters parameters = new Parameters();
    parameters.keyword("TYPE", "azure");
    String account = values.text("storageAccountName");
    if (StringUtils.isBlank(account)) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "DuckDbSecrets.Error.AzureAccount", name));
    }
    String endpoint = values.text("storageAccountEndpoint");
    String authentication = StringUtils.defaultIfBlank(values.text("authenticationType"), "Key");
    switch (authentication) {
      case "Managed Identity" -> {
        parameters.keyword("PROVIDER", "credential_chain");
        parameters.value("ACCOUNT_NAME", account);
      }
      case "SAS Token" -> {
        String blobEndpoint =
            StringUtils.defaultIfBlank(endpoint, "https://" + account + ".blob.core.windows.net");
        String token = StringUtils.removeStart(values.secret("sasToken"), "?");
        parameters.value(
            "CONNECTION_STRING",
            "BlobEndpoint=" + blobEndpoint + ";SharedAccessSignature=" + token);
      }
      default -> {
        StringBuilder connectionString =
            new StringBuilder("DefaultEndpointsProtocol=https;AccountName=")
                .append(account)
                .append(";AccountKey=")
                .append(values.secret("storageAccountKey"));
        if (StringUtils.isNotBlank(endpoint)) {
          connectionString.append(";BlobEndpoint=").append(endpoint);
        } else {
          connectionString.append(";EndpointSuffix=core.windows.net");
        }
        parameters.value("CONNECTION_STRING", connectionString.toString());
      }
    }
    return parameters;
  }

  /**
   * DuckDB takes the host and port of an endpoint, and whether to use TLS, separately.
   *
   * @param secure whether to use TLS when the endpoint has no scheme, or null to leave it to DuckDB
   */
  private static void endpoint(Parameters parameters, String endpoint, Boolean secure) {
    if (StringUtils.isBlank(endpoint)) {
      return;
    }
    String host = endpoint.trim();
    Boolean useSsl = secure;
    if (host.regionMatches(true, 0, "https://", 0, 8)) {
      host = host.substring(8);
      useSsl = true;
    } else if (host.regionMatches(true, 0, "http://", 0, 7)) {
      host = host.substring(7);
      useSsl = false;
    }
    host = StringUtils.removeEnd(host, "/");
    parameters.value("ENDPOINT", host);
    if (useSsl != null) {
      parameters.keyword("USE_SSL", useSsl.toString());
    }
  }

  /** What goes between the parentheses of the statement. */
  private static final class Parameters {
    private final List<String> clauses = new ArrayList<>();
    private final List<String> values = new ArrayList<>();

    /** A word of DuckDB's own, as part of the statement. */
    void keyword(String key, String word) {
      clauses.add(key + " " + word);
    }

    /** A value of the connection, left out when it is empty. */
    void value(String key, String value) {
      if (StringUtils.isNotEmpty(value)) {
        clauses.add(key + " ?");
        values.add(value);
      }
    }
  }

  /** The stored properties of a connection, with variables resolved and passwords decrypted. */
  private record Values(Map<String, Object> properties, IVariables variables) {
    String text(String key) {
      Object value = properties.get(key);
      return value == null ? null : StringUtils.trimToNull(variables.resolve(value.toString()));
    }

    String secret(String key) {
      String value = text(key);
      return value == null ? null : Encr.decryptPasswordOptionallyEncrypted(value);
    }

    boolean flag(String key) {
      Object value = properties.get(key);
      if (value instanceof Boolean bool) {
        return bool;
      }
      return value != null && "true".equalsIgnoreCase(variables.resolve(value.toString()).trim());
    }
  }
}
