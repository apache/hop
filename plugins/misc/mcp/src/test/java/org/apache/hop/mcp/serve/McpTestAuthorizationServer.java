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

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.function.UnaryOperator;

/**
 * An authorization server for tests: it signs access tokens with its own RSA key and publishes the
 * public key as a JWKS on a local port.
 */
final class McpTestAuthorizationServer implements AutoCloseable {
  static final String ISSUER = "https://login.example.com";
  static final String AUDIENCE = "https://hop.example.com/mcp";

  private final RSAKey key;
  private final HttpServer jwks;

  McpTestAuthorizationServer() throws JOSEException, IOException {
    key = newKey("signing");
    byte[] body = new JWKSet(key.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
    jwks = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    jwks.createContext(
        "/jwks",
        exchange -> {
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    jwks.start();
  }

  static RSAKey newKey(String id) throws JOSEException {
    return new RSAKeyGenerator(2048).keyID(id).generate();
  }

  URL jwksUrl() throws MalformedURLException {
    return URI.create("http://127.0.0.1:" + jwks.getAddress().getPort() + "/jwks").toURL();
  }

  /** A valid token for the given scope claim, valid for five minutes. */
  String token(String scope) throws JOSEException {
    return token(claims -> claims.claim("scope", scope));
  }

  /** A token with the usual claims, changed as given, signed with the server's key. */
  String token(UnaryOperator<JWTClaimsSet.Builder> change) throws JOSEException {
    return sign(key, change.apply(claims()).build());
  }

  static JWTClaimsSet.Builder claims() {
    return new JWTClaimsSet.Builder()
        .issuer(ISSUER)
        .audience(AUDIENCE)
        .subject("alice")
        .issueTime(new Date())
        .expirationTime(new Date(System.currentTimeMillis() + 300_000));
  }

  /** A valid token of the given type, such as {@code dpop+jwt}, signed with the server's key. */
  String tokenOfType(String type) throws JOSEException {
    return sign(key, claims().build(), type);
  }

  static String sign(RSAKey key, JWTClaimsSet claims) throws JOSEException {
    return sign(key, claims, "at+jwt");
  }

  private static String sign(RSAKey key, JWTClaimsSet claims, String type) throws JOSEException {
    SignedJWT jwt =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256)
                .keyID(key.getKeyID())
                .type(new JOSEObjectType(type))
                .build(),
            claims);
    jwt.sign(new RSASSASigner(key));
    return jwt.serialize();
  }

  @Override
  public void close() {
    jwks.stop(0);
  }
}
