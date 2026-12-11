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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * DuckDB secrets from Hop storage connections. The connection types are stand-ins with the keys and
 * property names of the real ones (S3Meta, MinioMeta, AzureMetadataType), which live in plugins
 * this one does not depend on.
 */
class DuckDbSecretsTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (Class<?> type : List.of(TestS3Connection.class, TestMinioConnection.class)) {
      String key = type.getAnnotation(HopMetadata.class).key();
      if (registry.findPluginWithId(MetadataPluginType.class, key) == null) {
        registry.registerPluginClass(type.getName(), MetadataPluginType.class, HopMetadata.class);
      }
    }
  }

  private static DuckDbSecrets.StoredConnection stored(String type, Object... keysAndValues) {
    Map<String, Object> properties = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      properties.put((String) keysAndValues[i], keysAndValues[i + 1]);
    }
    return new DuckDbSecrets.StoredConnection(type, properties);
  }

  private static DuckDbSecrets.SecretStatement secret(
      DuckDbSecrets.StoredConnection stored, String scope) throws HopDatabaseException {
    return DuckDbSecrets.createSecret("My Bucket", stored, scope, new Variables());
  }

  /** The statement has these clauses, and the values are apart from it. */
  private static void assertSecret(
      String clauses, List<String> values, DuckDbSecrets.SecretStatement secret) {
    assertEquals(
        "CREATE OR REPLACE SECRET \"My Bucket\" IN connection (" + clauses + ")", secret.sql());
    assertEquals(values, secret.values());
  }

  @Test
  void theSettingListsConnectionsWithAnOptionalScope() {
    assertEquals(
        List.of(
            new DuckDbSecrets.StorageConnection("lake", null),
            new DuckDbSecrets.StorageConnection("archive", "s3://archive-bucket"),
            new DuckDbSecrets.StorageConnection("azure", null)),
        DuckDbSecrets.parse(" lake , archive = s3://archive-bucket,, azure="));
    assertTrue(DuckDbSecrets.parse("  ").isEmpty());
    assertTrue(DuckDbSecrets.parse(null).isEmpty());
  }

  @Test
  void theSecretIsNamedAfterTheConnection() throws Exception {
    String sql =
        DuckDbSecrets.createSecret(
                "My \"lake\"/1", stored(DuckDbSecrets.S3_CONNECTION), null, new Variables())
            .sql();
    assertTrue(
        sql.startsWith("CREATE OR REPLACE SECRET \"My \"\"lake\"\"/1\" IN connection ("), sql);
  }

  @Test
  void s3AccessKeysWithAnEncryptedSecretAndVariables() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("REGION", "eu-west-1");
    assertSecret(
        "TYPE s3, KEY_ID ?, SECRET ?, REGION ?",
        List.of("AKIA123", "s3cr'et", "eu-west-1"),
        DuckDbSecrets.createSecret(
            "My Bucket",
            stored(
                DuckDbSecrets.S3_CONNECTION,
                "authenticationType",
                "ACCESS_KEYS",
                "accessKey",
                "AKIA123",
                "secretKey",
                Encr.encryptPasswordIfNotUsingVariables("s3cr'et"),
                "region",
                "${REGION}"),
            null,
            variables));
  }

  @Test
  void s3WithTheDefaultCredentialsUsesTheCredentialChain() throws Exception {
    assertSecret(
        "TYPE s3, PROVIDER credential_chain",
        List.of(),
        secret(stored(DuckDbSecrets.S3_CONNECTION, "authenticationType", "DEFAULT"), null));
    assertSecret(
        "TYPE s3, PROVIDER credential_chain",
        List.of(),
        secret(stored(DuckDbSecrets.S3_CONNECTION), null));
  }

  @Test
  void s3WithAProfile() throws Exception {
    for (String authentication : List.of("DEFAULT", "CREDENTIALS_FILE")) {
      assertSecret(
          "TYPE s3, PROVIDER credential_chain, PROFILE ?",
          List.of("etl"),
          secret(
              stored(
                  DuckDbSecrets.S3_CONNECTION,
                  "authenticationType",
                  authentication,
                  "profileName",
                  "etl"),
              null));
    }
  }

  @Test
  void s3WithItsOwnCredentialsFileIsRefused() {
    for (String authentication : List.of("CREDENTIALS_FILE", "")) {
      DuckDbSecrets.StoredConnection stored =
          stored(
              DuckDbSecrets.S3_CONNECTION,
              "authenticationType",
              authentication,
              "credentialsFile",
              "/etc/aws/etl-credentials",
              "profileName",
              "etl");
      HopDatabaseException e = assertThrows(HopDatabaseException.class, () -> secret(stored, null));
      assertTrue(e.getMessage().contains("'My Bucket'"), e.getMessage());
      assertTrue(e.getMessage().contains("AWS_SHARED_CREDENTIALS_FILE"), e.getMessage());
    }
  }

  @Test
  void s3IgnoresACredentialsFileThatItsAuthenticationDoesNotUse() throws Exception {
    assertSecret(
        "TYPE s3, PROVIDER credential_chain",
        List.of(),
        secret(
            stored(
                DuckDbSecrets.S3_CONNECTION,
                "authenticationType",
                "DEFAULT",
                "credentialsFile",
                "/etc/aws/etl-credentials"),
            null));
  }

  @Test
  void s3WithoutAnAuthenticationTypeUsesTheAccessKeysItHas() throws Exception {
    assertSecret(
        "TYPE s3, KEY_ID ?, SECRET ?",
        List.of("AKIA123", "secret"),
        secret(
            stored(DuckDbSecrets.S3_CONNECTION, "accessKey", "AKIA123", "secretKey", "secret"),
            null));
  }

  @Test
  void s3AnonymousOnACompatibleEndpointWithPathStyleUrls() throws Exception {
    assertSecret(
        "TYPE s3, ENDPOINT ?, USE_SSL false, URL_STYLE ?, SCOPE ?",
        List.of("storage.local:9000", "path", "s3://public"),
        secret(
            stored(
                DuckDbSecrets.S3_CONNECTION,
                "authenticationType",
                "ANONYMOUS",
                "endpoint",
                "http://storage.local:9000/",
                "pathStyleAccess",
                Boolean.TRUE),
            "s3://public"));
  }

  @Test
  void minioIsS3WithPathStyleUrls() throws Exception {
    assertSecret(
        "TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, USE_SSL false, URL_STYLE ?",
        List.of("minioadmin", "minio-pw", "minio:9000", "path"),
        secret(
            stored(
                DuckDbSecrets.MINIO_CONNECTION,
                "accessKey",
                "minioadmin",
                "secretKey",
                "minio-pw",
                "endPointHostname",
                "minio",
                "endPointPort",
                "9000",
                "endPointSecure",
                Boolean.FALSE),
            null));
  }

  @Test
  void azureWithAnAccountKey() throws Exception {
    assertSecret(
        "TYPE azure, CONNECTION_STRING ?",
        List.of(
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=a2V5;"
                + "EndpointSuffix=core.windows.net"),
        secret(
            stored(
                DuckDbSecrets.AZURE_CONNECTION,
                "storageAccountName",
                "acct",
                "storageAccountKey",
                "a2V5"),
            null));
  }

  @Test
  void azureWithASharedAccessSignature() throws Exception {
    assertSecret(
        "TYPE azure, CONNECTION_STRING ?",
        List.of("BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=1&sig=x"),
        secret(
            stored(
                DuckDbSecrets.AZURE_CONNECTION,
                "storageAccountName",
                "acct",
                "authenticationType",
                "SAS Token",
                "sasToken",
                "?sv=1&sig=x"),
            null));
  }

  @Test
  void azureWithTheAzureLogin() throws Exception {
    assertSecret(
        "TYPE azure, PROVIDER credential_chain, ACCOUNT_NAME ?",
        List.of("acct"),
        secret(
            stored(
                DuckDbSecrets.AZURE_CONNECTION,
                "storageAccountName",
                "acct",
                "authenticationType",
                "Managed Identity"),
            null));
  }

  @Test
  void azureNeedsAnAccount() {
    assertThrows(
        HopDatabaseException.class, () -> secret(stored(DuckDbSecrets.AZURE_CONNECTION), null));
  }

  @Test
  void googleStorageIsRefusedWithTheReason() {
    HopDatabaseException refused =
        assertThrows(
            HopDatabaseException.class,
            () -> secret(stored(DuckDbSecrets.GOOGLE_STORAGE_CONNECTION), null));
    assertTrue(refused.getMessage().contains("HMAC"), refused.getMessage());
  }

  /** The connection is found by type key, read as stored, with its password still encrypted. */
  @Test
  void aConnectionIsFoundByNameAmongTheInstalledTypes() throws Exception {
    MemoryMetadataProvider provider = new MemoryMetadataProvider();
    TestMinioConnection minio = new TestMinioConnection();
    minio.setName("lake");
    minio.setAccessKey("minioadmin");
    minio.setSecretKey("minio-pw");
    provider.getSerializer(TestMinioConnection.class).save(minio);

    DuckDbSecrets.StoredConnection found = DuckDbSecrets.find(provider, "lake");

    assertNotNull(found);
    assertEquals(DuckDbSecrets.MINIO_CONNECTION, found.type());
    assertEquals("minioadmin", found.properties().get("accessKey"));
    assertEquals(
        "minio-pw",
        Encr.decryptPasswordOptionallyEncrypted((String) found.properties().get("secretKey")));
    assertNull(DuckDbSecrets.find(provider, "nothing"));
  }

  @Getter
  @Setter
  @HopMetadata(key = "s3-connection", name = "S3 stand-in")
  public static class TestS3Connection extends HopMetadataBase implements IHopMetadata {
    @HopMetadataProperty private String accessKey;

    @HopMetadataProperty(password = true)
    private String secretKey;
  }

  @Getter
  @Setter
  @HopMetadata(key = "minio-connection", name = "MinIO stand-in")
  public static class TestMinioConnection extends HopMetadataBase implements IHopMetadata {
    @HopMetadataProperty private String accessKey;

    @HopMetadataProperty(password = true)
    private String secretKey;

    @HopMetadataProperty private String endPointHostname;
  }

  @Getter
  @Setter
  @HopMetadata(key = "azure-connection", name = "Azure stand-in")
  public static class TestAzureConnection extends HopMetadataBase implements IHopMetadata {
    @HopMetadataProperty private String storageAccountName;

    @HopMetadataProperty(password = true)
    private String storageAccountKey;
  }
}
