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
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.jwk.source.JWKSourceBuilder;
import com.nimbusds.jose.proc.BadJOSEException;
import com.nimbusds.jose.proc.DefaultJOSEObjectTypeVerifier;
import com.nimbusds.jose.proc.JWSVerificationKeySelector;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jose.util.DefaultResourceRetriever;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.proc.ConfigurableJWTProcessor;
import com.nimbusds.jwt.proc.DefaultJWTClaimsVerifier;
import com.nimbusds.jwt.proc.DefaultJWTProcessor;
import java.net.URL;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;

/**
 * Checks the OAuth access tokens of HTTP requests: a JWT signed with a key of the authorization
 * server, from the configured issuer, for the configured audience, not expired. Hop doesn't issue
 * tokens and doesn't introspect opaque ones.
 */
public final class McpTokenVerifier {
  /** Asymmetric algorithms only: a shared secret would let Hop sign tokens too. */
  static final Set<JWSAlgorithm> ALGORITHMS =
      Set.of(
          JWSAlgorithm.RS256,
          JWSAlgorithm.RS384,
          JWSAlgorithm.RS512,
          JWSAlgorithm.PS256,
          JWSAlgorithm.PS384,
          JWSAlgorithm.PS512,
          JWSAlgorithm.ES256,
          JWSAlgorithm.ES384,
          JWSAlgorithm.ES512);

  private static final int JWKS_TIMEOUT_MILLIS = 5000;
  private static final int JWKS_SIZE_LIMIT = 512 * 1024;

  private final ConfigurableJWTProcessor<SecurityContext> processor;

  /**
   * @param issuer the issuer a token has to name in its {@code iss} claim
   * @param audience what the {@code aud} claim of a token has to contain
   * @param jwksUrl where the issuer publishes its signing keys
   */
  public McpTokenVerifier(String issuer, String audience, URL jwksUrl) {
    this(
        issuer,
        audience,
        JWKSourceBuilder.<SecurityContext>create(
                jwksUrl,
                new DefaultResourceRetriever(
                    JWKS_TIMEOUT_MILLIS, JWKS_TIMEOUT_MILLIS, JWKS_SIZE_LIMIT))
            .retrying(true)
            .build());
  }

  McpTokenVerifier(String issuer, String audience, JWKSource<SecurityContext> keys) {
    processor = new DefaultJWTProcessor<>();
    // RFC 9068 access tokens are typed at+jwt; many servers still send JWT or no type.
    processor.setJWSTypeVerifier(
        new DefaultJOSEObjectTypeVerifier<>(
            JOSEObjectType.JWT, new JOSEObjectType("at+jwt"), null));
    processor.setJWSKeySelector(new JWSVerificationKeySelector<>(ALGORITHMS, keys));
    processor.setJWTClaimsSetVerifier(
        new DefaultJWTClaimsVerifier<>(
            Set.of(audience),
            new JWTClaimsSet.Builder().issuer(issuer).build(),
            Set.of("exp"),
            null));
  }

  /**
   * Who a token belongs to and what it allows.
   *
   * @param token the bearer token of a request
   * @return the caller, with the Hop scopes the token carries, possibly none
   * @throws InvalidTokenException when the token isn't valid, with a reason for the log only
   */
  public McpCaller verify(String token) throws InvalidTokenException {
    JWTClaimsSet claims;
    try {
      claims = processor.process(token, null);
    } catch (ParseException | BadJOSEException e) {
      throw new InvalidTokenException(e.getMessage(), false);
    } catch (JOSEException e) {
      // Such as the keys of the authorization server not being available.
      throw new InvalidTokenException(e.getMessage(), true);
    }
    return new McpCaller(subject(claims), McpScope.granted(scopes(claims)));
  }

  private static String subject(JWTClaimsSet claims) {
    String subject = claims.getSubject();
    for (String claim : List.of("client_id", "azp")) {
      if (StringUtils.isNotBlank(subject)) {
        break;
      }
      subject = claims.getClaim(claim) instanceof String value ? value : null;
    }
    return StringUtils.defaultIfBlank(subject, McpCaller.UNKNOWN_SUBJECT);
  }

  /**
   * The scopes of a token: a space-separated {@code scope} claim (RFC 9068), or {@code scp} as a
   * string or a list, as some authorization servers send it.
   */
  static List<String> scopes(JWTClaimsSet claims) {
    List<String> scopes = new ArrayList<>();
    for (String claim : List.of("scope", "scp")) {
      Object value = claims.getClaim(claim);
      if (value instanceof String text) {
        for (String scope : StringUtils.split(text)) {
          scopes.add(scope);
        }
      } else if (value instanceof List<?> list) {
        for (Object scope : list) {
          if (scope instanceof String text) {
            scopes.add(text);
          }
        }
      }
    }
    return scopes;
  }

  /** A token Hop doesn't accept. */
  public static final class InvalidTokenException extends Exception {
    private final boolean serverSide;

    InvalidTokenException(String message, boolean serverSide) {
      super(message);
      this.serverSide = serverSide;
    }

    /** True when the token couldn't be checked, such as when the signing keys can't be read. */
    public boolean isServerSide() {
      return serverSide;
    }
  }
}
