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

package org.apache.hop.www;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import org.eclipse.jetty.security.PropertyUserStore;
import org.eclipse.jetty.security.UserIdentity;
import org.eclipse.jetty.security.authentication.BasicAuthenticator;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.security.Credential;
import org.eclipse.jetty.util.security.Password;

/**
 * Logins with a name or password outside of ASCII.
 *
 * <p>Jetty takes the Authorization header and a password file for Latin-1. Hop, browsers and most
 * editors write UTF-8, so that a password such as {@code contraseña} was refused.
 */
final class LoginEncoding {

  private LoginEncoding() {}

  /**
   * Text that was read as Latin-1: in UTF-8 when its bytes are, and as it is otherwise, such as the
   * login of a client that does send Latin-1.
   */
  static String decode(String text) {
    if (text == null || !StandardCharsets.ISO_8859_1.newEncoder().canEncode(text)) {
      return text;
    }
    try {
      ByteBuffer bytes = ByteBuffer.wrap(text.getBytes(StandardCharsets.ISO_8859_1));
      return StandardCharsets.UTF_8.newDecoder().decode(bytes).toString();
    } catch (CharacterCodingException e) {
      return text;
    }
  }

  static BasicAuthenticator authenticator() {
    return new BasicAuthenticator() {
      @Override
      public UserIdentity login(
          String username, Object password, Request request, Response response) {
        String name = decode(username);
        Object secret = password instanceof String text ? decode(text) : password;
        UserIdentity user = super.login(name, secret, request, response);
        if (user == null && !(name.equals(username) && secret.equals(password))) {
          // As before: a login service of its own, or an MD5 entry, can hold it that way
          user = super.login(username, password, request, response);
        }
        return user;
      }
    };
  }

  /** The users of a password file. */
  static PropertyUserStore userStore() {
    return new PropertyUserStore() {
      @Override
      public void addUser(String username, Credential credential, String[] roles) {
        // The login as it was sent finds the user as it was read
        super.addUser(username, credential, roles);
        super.addUser(
            decode(username),
            credential instanceof Password password
                ? new Password(decode(password.toString()))
                : credential,
            roles);
      }
    };
  }
}
