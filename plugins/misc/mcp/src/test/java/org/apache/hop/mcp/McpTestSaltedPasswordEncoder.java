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

package org.apache.hop.mcp;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.HexFormat;
import org.apache.hop.core.encryption.ITwoWayPasswordEncoder;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPlugin;

/**
 * Encodes a password differently each time, as the AES2 encoder does with its random IV: a random
 * salt, then the password in hexadecimal. Not encryption, for tests only.
 */
@TwoWayPasswordEncoderPlugin(
    id = McpTestSaltedPasswordEncoder.ID,
    name = "MCP test salted encoder",
    description = "For tests")
public class McpTestSaltedPasswordEncoder implements ITwoWayPasswordEncoder {
  public static final String ID = "McpTestSalted";
  public static final String PREFIX = "Salted ";
  private static final int SALT_LENGTH = 8;
  private static final SecureRandom RANDOM = new SecureRandom();

  @Override
  public void init() {
    // Nothing to set up
  }

  @Override
  public String encode(String password) {
    return encode(password, true);
  }

  @Override
  public String encode(String password, boolean includePrefix) {
    if (password == null) {
      return null;
    }
    byte[] salt = new byte[SALT_LENGTH / 2];
    RANDOM.nextBytes(salt);
    String encoded =
        HexFormat.of().formatHex(salt)
            + HexFormat.of().formatHex(password.getBytes(StandardCharsets.UTF_8));
    return includePrefix ? PREFIX + encoded : encoded;
  }

  @Override
  public String decode(String encodedPassword, boolean optionallyEncrypted) {
    if (encodedPassword == null) {
      return null;
    }
    if (encodedPassword.startsWith(PREFIX)) {
      return decodeInternal(encodedPassword.substring(PREFIX.length()));
    }
    return optionallyEncrypted ? encodedPassword : decodeInternal(encodedPassword);
  }

  @Override
  public String decode(String encodedPassword) {
    return decode(encodedPassword, false);
  }

  @Override
  public String[] getPrefixes() {
    return new String[] {PREFIX};
  }

  private static String decodeInternal(String encoded) {
    return new String(
        HexFormat.of().parseHex(encoded.substring(SALT_LENGTH)), StandardCharsets.UTF_8);
  }
}
