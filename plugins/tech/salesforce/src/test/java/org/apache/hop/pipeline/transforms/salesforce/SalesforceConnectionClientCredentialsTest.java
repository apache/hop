/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.pipeline.transforms.salesforce;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import com.sforce.soap.partner.DeleteResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mockito;

/** Client credentials flow against a fake token endpoint and a fake SOAP endpoint. */
@WireMockTest
class SalesforceConnectionClientCredentialsTest {
  private static final String TOKEN_PATH = "/services/oauth2/token";
  private static final String SOAP_PATH = "/services/Soap/u/64.0";
  private static final String RENEWED = "renewed";

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private ILogChannel log;
  private WireMock wireMock;
  private String baseUrl;

  @BeforeAll
  static void setUpClass() throws HopException {
    PluginRegistry.addPluginType(TwoWayPasswordEncoderPluginType.getInstance());
    PluginRegistry.init();
    Encr.init(Const.NVL(EnvUtil.getSystemProperty(Const.HOP_PASSWORD_ENCODER_PLUGIN), "Hop"));
  }

  @BeforeEach
  void setUp(WireMockRuntimeInfo info) {
    log = Mockito.mock(ILogChannel.class);
    wireMock = info.getWireMock();
    baseUrl = info.getHttpBaseUrl();
  }

  @Test
  void connectRequestsTokenAndCallsTheApi() throws Exception {
    stubTokens(baseUrl);
    stubTimestamp();

    SalesforceConnection connection = connection(baseUrl, "s3cr&t=");
    connection.connect();

    assertEquals("token1", connection.getOauthAccessToken());
    assertEquals(baseUrl, connection.getOauthInstanceUrl());
    assertNotNull(connection.getServerTimestamp());
    wireMock.verifyThat(
        1,
        postRequestedFor(urlEqualTo(TOKEN_PATH))
            .withHeader("Content-Type", equalTo("application/x-www-form-urlencoded"))
            .withRequestBody(
                equalTo("grant_type=client_credentials&client_id=id&client_secret=s3cr%26t%3D")));
    wireMock.verifyThat(
        postRequestedFor(urlEqualTo(SOAP_PATH)).withRequestBody(containing("token1")));
  }

  @Test
  void configuredUrlIsUsedWithoutInstanceUrlInTheResponse() throws Exception {
    wireMock.register(
        post(urlEqualTo(TOKEN_PATH))
            .willReturn(aResponse().withBody("{\"access_token\":\"token1\"}")));
    stubTimestamp();

    for (String url : new String[] {baseUrl + "/", baseUrl + TOKEN_PATH}) {
      SalesforceConnection connection = connection(url, "secret");
      connection.connect();
      assertEquals(baseUrl, connection.getOauthInstanceUrl());
    }
  }

  @Test
  void rejectedCredentialsAreReported() throws Exception {
    wireMock.register(
        post(urlEqualTo(TOKEN_PATH))
            .willReturn(
                aResponse()
                    .withStatus(400)
                    .withBody(
                        SalesforceTestUtils.buildOAuthErrorResponse(
                            "invalid_grant", "no client credentials user enabled"))));

    SalesforceConnection connection = connection(baseUrl, "secret");
    HopException e = assertThrows(HopException.class, connection::connect);
    assertTrue(Const.getStackTracker(e).contains("no client credentials user enabled"));
  }

  @Test
  void errorWithoutBodyIsReported() throws Exception {
    wireMock.register(post(urlEqualTo(TOKEN_PATH)).willReturn(aResponse().withStatus(503)));

    SalesforceConnection connection = connection(baseUrl, "secret");
    HopException e = assertThrows(HopException.class, connection::connect);
    assertTrue(Const.getStackTracker(e).contains("503"));
  }

  @Test
  void connectFailsWhenTheApiRejectsTheToken() throws Exception {
    stubTokens(baseUrl);
    wireMock.register(post(urlEqualTo(SOAP_PATH)).willReturn(expiredSession()));

    assertThrows(HopException.class, connection(baseUrl, "secret")::connect);
  }

  @Test
  void expiredSessionGetsNewTokenWhenWriting() throws Exception {
    stubTokens(baseUrl);
    stubTimestamp();
    stubExpiredThenOk(
        "delete>",
        "<deleteResponse><result><id>001</id><success>true</success></result></deleteResponse>");

    SalesforceConnection connection = connection(baseUrl, "secret");
    connection.connect();
    DeleteResult[] results = connection.delete(new String[] {"001"});

    assertTrue(results[0].isSuccess());
    assertRenewedOnce(connection);
  }

  @Test
  void expiredSessionGetsNewTokenWhenFetchingMoreRows() throws Exception {
    stubTokens(baseUrl);
    stubTimestamp();
    wireMock.register(
        post(urlEqualTo(SOAP_PATH))
            .withRequestBody(containing("query>"))
            .willReturn(soap("<queryResponse>" + queryResult(false) + "</queryResponse>")));
    stubExpiredThenOk(
        "queryMore>", "<queryMoreResponse>" + queryResult(true) + "</queryMoreResponse>");

    SalesforceConnection connection = connection(baseUrl, "secret");
    connection.connect();
    connection.setSql("SELECT Id FROM Account");
    connection.query(true);

    assertTrue(connection.queryMore());
    assertTrue(connection.getQueryResult().isDone());
    assertRenewedOnce(connection);
  }

  @Test
  void expiredSessionGetsNewTokenWithJwt() throws Exception {
    stubTokens(baseUrl);
    stubExpiredThenOk(
        "delete>",
        "<deleteResponse><result><id>001</id><success>true</success></result></deleteResponse>");

    SalesforceConnection connection =
        SalesforceConnection.createJwtConnection(
            log,
            "user",
            "key",
            SalesforceTestUtils.privateKeyToPem(
                SalesforceTestUtils.generateTestKeyPair().getPrivate()),
            baseUrl);
    connection.connect();

    assertTrue(connection.delete(new String[] {"001"})[0].isSuccess());
    assertRenewedOnce(connection);
  }

  @Test
  void missingSettingsAreReported() {
    for (String[] s :
        new String[][] {{null, "secret", "url"}, {"id", "", "url"}, {"id", "secret", null}}) {
      assertThrows(
          HopException.class,
          () -> SalesforceConnection.createClientCredentialsConnection(log, s[0], s[1], s[2]));
    }
  }

  @Test
  void metadataResolvesVariables() throws Exception {
    stubTokens(baseUrl);
    stubTimestamp();
    Variables variables = new Variables();
    variables.setVariable("ID", "id");
    variables.setVariable("SECRET", Encr.encryptPasswordIfNotUsingVariables("secret"));
    variables.setVariable("URL", baseUrl);

    metadata("${ID}", "${SECRET}", "${URL}").testConnection(variables, log);

    wireMock.verifyThat(
        postRequestedFor(urlEqualTo(TOKEN_PATH))
            .withRequestBody(containing("client_id=id&client_secret=secret")));
  }

  @Test
  void clientSecretIsSavedEncrypted() throws Exception {
    var parser =
        new org.apache.hop.metadata.serializer.json.JsonMetadataParser<>(
            org.apache.hop.metadata.salesforce.SalesforceConnection.class,
            new MemoryMetadataProvider());

    var json = parser.getJsonObject(metadata("id", "secret", baseUrl));
    String saved = (String) json.get("oauth_client_secret");
    assertTrue(saved.startsWith(Encr.PASSWORD_ENCRYPTED_PREFIX), saved);
    assertEquals("secret", load(parser, json.toJSONString()).getOauthClientSecret());

    // Connections saved by earlier versions have the plain text secret
    json.put("oauth_client_secret", "secret");
    assertEquals("secret", load(parser, json.toJSONString()).getOauthClientSecret());
    assertFalse(load(parser, json.toJSONString()).isOAuthAuthentication());
  }

  private static org.apache.hop.metadata.salesforce.SalesforceConnection load(
      org.apache.hop.metadata.serializer.json.JsonMetadataParser<
              org.apache.hop.metadata.salesforce.SalesforceConnection>
          parser,
      String json)
      throws Exception {
    try (var jsonParser = new com.fasterxml.jackson.core.JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      return parser.loadJsonObject(
          org.apache.hop.metadata.salesforce.SalesforceConnection.class, jsonParser);
    }
  }

  private static org.apache.hop.metadata.salesforce.SalesforceConnection metadata(
      String id, String secret, String url) {
    var metadata = new org.apache.hop.metadata.salesforce.SalesforceConnection("test");
    metadata.setAuthenticationType(SalesforceConnection.OAUTH_CLIENT_CREDENTIALS);
    metadata.setOauthClientId(id);
    metadata.setOauthClientSecret(secret);
    metadata.setOauthInstanceUrl(url);
    return metadata;
  }

  private SalesforceConnection connection(String url, String secret) throws HopException {
    return SalesforceConnection.createClientCredentialsConnection(log, "id", secret, url);
  }

  private void assertRenewedOnce(SalesforceConnection connection) {
    assertEquals("token2", connection.getOauthAccessToken());
    wireMock.verifyThat(2, postRequestedFor(urlEqualTo(TOKEN_PATH)));
  }

  /** The first token request returns token1, the next ones token2. */
  private void stubTokens(String instanceUrl) {
    wireMock.register(
        post(urlEqualTo(TOKEN_PATH))
            .inScenario("tokens")
            .whenScenarioStateIs(Scenario.STARTED)
            .willSetStateTo(RENEWED)
            .willReturn(
                aResponse()
                    .withBody(
                        SalesforceTestUtils.buildOAuthTokenResponse("token1", null, instanceUrl))));
    wireMock.register(
        post(urlEqualTo(TOKEN_PATH))
            .inScenario("tokens")
            .whenScenarioStateIs(RENEWED)
            .willReturn(
                aResponse()
                    .withBody(
                        SalesforceTestUtils.buildOAuthTokenResponse("token2", null, instanceUrl))));
  }

  private void stubTimestamp() {
    wireMock.register(
        post(urlEqualTo(SOAP_PATH))
            .withRequestBody(containing("getServerTimestamp"))
            .willReturn(
                soap(
                    "<getServerTimestampResponse><result><timestamp>2026-12-16T10:00:00.000Z"
                        + "</timestamp></result></getServerTimestampResponse>")));
  }

  /** The operation fails with token1 and works with token2. */
  private void stubExpiredThenOk(String operation, String response) {
    wireMock.register(
        post(urlEqualTo(SOAP_PATH))
            .withRequestBody(containing(operation))
            .withRequestBody(containing("token1"))
            .willReturn(expiredSession()));
    wireMock.register(
        post(urlEqualTo(SOAP_PATH))
            .withRequestBody(containing(operation))
            .withRequestBody(containing("token2"))
            .willReturn(soap(response)));
  }

  private static String queryResult(boolean done) {
    return "<result><done>"
        + done
        + "</done><queryLocator>"
        + (done ? "" : "loc-1")
        + "</queryLocator><size>0</size></result>";
  }

  private static com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder soap(
      String body) {
    return aResponse()
        .withHeader("Content-Type", "text/xml;charset=UTF-8")
        .withBody(
            "<soapenv:Envelope xmlns:soapenv=\"http://schemas.xmlsoap.org/soap/envelope/\""
                + " xmlns=\"urn:partner.soap.sforce.com\""
                + " xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"><soapenv:Body>"
                + body
                + "</soapenv:Body></soapenv:Envelope>");
  }

  private static com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder expiredSession() {
    return soap("<soapenv:Fault><faultcode>INVALID_SESSION_ID</faultcode><faultstring>"
            + "INVALID_SESSION_ID: Invalid Session ID found in SessionHeader: Illegal Session"
            + "</faultstring></soapenv:Fault>")
        .withStatus(500);
  }
}
