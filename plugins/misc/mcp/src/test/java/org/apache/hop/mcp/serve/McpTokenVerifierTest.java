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

package org.apache.hop.mcp.serve;

import static org.apache.hop.mcp.serve.McpTestAuthorizationServer.AUDIENCE;
import static org.apache.hop.mcp.serve.McpTestAuthorizationServer.ISSUER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.PlainJWT;
import com.nimbusds.jwt.SignedJWT;
import java.net.URI;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class McpTokenVerifierTest {
  private static McpTestAuthorizationServer authorization;
  private static McpTokenVerifier verifier;

  @BeforeAll
  static void beforeAll() throws Exception {
    authorization = new McpTestAuthorizationServer();
    verifier = new McpTokenVerifier(ISSUER, AUDIENCE, authorization.jwksUrl());
  }

  @AfterAll
  static void afterAll() {
    authorization.close();
  }

  @Test
  void aValidTokenNamesTheCallerAndItsHopScopes() throws Exception {
    McpCaller caller = verifier.verify(authorization.token("openid hop.read profile"));

    assertEquals("alice", caller.subject());
    assertEquals(Set.of(McpScope.READ), caller.scopes());
  }

  @Test
  void accessTokensMayBeTypedOrNot() throws Exception {
    for (String type : List.of("at+jwt", "JWT")) {
      assertEquals("alice", verifier.verify(authorization.tokenOfType(type)).subject(), type);
    }
  }

  @Test
  void scopesComeFromScopeOrScp() throws Exception {
    assertEquals(
        Set.of(McpScope.READ),
        verifier.verify(authorization.token(c -> c.claim("scp", "hop.read"))).scopes());
    assertEquals(
        Set.of(McpScope.READ),
        verifier
            .verify(authorization.token(c -> c.claim("scp", List.of("x", "hop.read"))))
            .scopes());
    assertEquals(Set.of(), verifier.verify(authorization.token("read hop")).scopes());
    assertEquals(Set.of(), verifier.verify(authorization.token(c -> c)).scopes());
  }

  @Test
  void withoutASubjectTheClientIsTheCaller() throws Exception {
    assertEquals(
        "reporting-agent",
        verifier
            .verify(authorization.token(c -> c.subject(null).claim("client_id", "reporting-agent")))
            .subject());
    assertEquals(
        "unknown",
        verifier
            .verify(authorization.token(c -> c.subject(null).claim("scope", "hop.read")))
            .subject());
  }

  static Stream<Arguments> refusedTokens() {
    Date past = new Date(System.currentTimeMillis() - 600_000);
    Date future = new Date(System.currentTimeMillis() + 600_000);
    return Stream.of(
        Arguments.of(
            "expired", (Callable<String>) () -> authorization.token(c -> c.expirationTime(past))),
        Arguments.of(
            "without expiry",
            (Callable<String>) () -> authorization.token(c -> c.expirationTime(null))),
        Arguments.of(
            "not valid yet",
            (Callable<String>) () -> authorization.token(c -> c.notBeforeTime(future))),
        Arguments.of(
            "other issuer",
            (Callable<String>)
                () -> authorization.token(c -> c.issuer("https://evil.example.com"))),
        Arguments.of(
            "other audience",
            (Callable<String>)
                () -> authorization.token(c -> c.audience("https://other.example.com"))),
        Arguments.of(
            "other key, same key id",
            (Callable<String>)
                () ->
                    McpTestAuthorizationServer.sign(
                        McpTestAuthorizationServer.newKey("signing"),
                        McpTestAuthorizationServer.claims().build())),
        Arguments.of("shared secret", (Callable<String>) McpTokenVerifierTest::hmacToken),
        Arguments.of(
            "unsigned",
            (Callable<String>)
                () -> new PlainJWT(McpTestAuthorizationServer.claims().build()).serialize()),
        Arguments.of("other type", (Callable<String>) () -> authorization.tokenOfType("dpop+jwt")),
        Arguments.of("not a JWT", (Callable<String>) () -> "hop.read"));
  }

  private static String hmacToken() throws Exception {
    SignedJWT jwt =
        new SignedJWT(
            new JWSHeader(JWSAlgorithm.HS256), McpTestAuthorizationServer.claims().build());
    jwt.sign(new MACSigner("a shared secret of at least thirty-two bytes"));
    return jwt.serialize();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("refusedTokens")
  void aTokenHopCantTrustIsRefused(String what, Callable<String> token) throws Exception {
    String value = token.call();

    McpTokenVerifier.InvalidTokenException e =
        assertThrows(McpTokenVerifier.InvalidTokenException.class, () -> verifier.verify(value));

    assertFalse(e.isServerSide(), e.getMessage());
  }

  @Test
  void unreadableKeysAreTheServersProblem() throws Exception {
    McpTokenVerifier offline =
        new McpTokenVerifier(ISSUER, AUDIENCE, URI.create("http://127.0.0.1:9/jwks").toURL());
    String token = authorization.token("hop.read");

    McpTokenVerifier.InvalidTokenException e =
        assertThrows(McpTokenVerifier.InvalidTokenException.class, () -> offline.verify(token));

    assertTrue(e.isServerSide(), e.getMessage());
  }
}
