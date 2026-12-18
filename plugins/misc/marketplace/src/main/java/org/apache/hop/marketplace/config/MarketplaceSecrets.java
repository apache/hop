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

package org.apache.hop.marketplace.config;

import org.apache.hop.core.http.HttpSecrets;

/**
 * Password handling for marketplace repository credentials.
 *
 * <p>Repository passwords used to be written to hop-config.json in clear text. They now pass
 * through Hop's two-way password encoder on the way out ({@code Encrypted 2be98afc...}) and back
 * through it on the way in, the same way Hop server and database passwords are handled. The work is
 * done by {@link HttpSecrets}, which template catalogs share.
 *
 * <p>This is obfuscation, not encryption: the encoder key is not a secret, so anyone with the
 * config file and a Hop install can recover the password. It keeps credentials from being readable
 * over a shoulder, in a screenshot or in a diff — nothing more. Point the password at a variable
 * ({@code ${MY_TOKEN}}), a variable resolver expression, or one of the {@code HOP_MARKETPLACE_*}
 * environment variables when the secret must not live in the file at all.
 */
public final class MarketplaceSecrets {

  private MarketplaceSecrets() {}

  /** See {@link HttpSecrets#encode(String)}. */
  public static String encode(String password) {
    return HttpSecrets.encode(password);
  }

  /** See {@link HttpSecrets#decode(String)}. */
  public static String decode(String password) {
    return HttpSecrets.decode(password);
  }

  /**
   * Resolve variables and variable resolver expressions in a credential. Unresolvable expressions
   * come back unchanged — that reaches the server as a bad password, which {@link
   * MarketplaceHttp#authHint} explains.
   */
  public static String resolve(String value) {
    return HttpSecrets.resolve(value);
  }

  /** Writes the obfuscated form of a password field. */
  public static class Serializer extends HttpSecrets.Serializer {}

  /** Reads a password field, obfuscated or (legacy) clear text. */
  public static class Deserializer extends HttpSecrets.Deserializer {}
}
