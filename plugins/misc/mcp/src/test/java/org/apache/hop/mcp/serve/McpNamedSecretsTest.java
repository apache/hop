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

package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class McpNamedSecretsTest {
  private static final McpRedactor REDACTOR = new McpRedactor("*PASSWORD*,*PIN*");

  private static String redacted(String text) {
    return REDACTOR.redactLog(text, Set.of());
  }

  @ParameterizedTest
  @CsvSource(
      delimiterString = "->",
      quoteCharacter = '~',
      textBlock =
          """
          export DB_PASSWORD="s3 cr3t"              -> export DB_PASSWORD="********"
          export KEY_PASSPHRASE="s3cr3t"            -> export KEY_PASSPHRASE="********"
          connect(password="s3cr3t", token='s3cr3t') -> connect(password="********", token='********')
          password = "s3cr3t"                       -> password = "********"
          const apiKey = `s3cr3t`;                  -> const apiKey = `********`;
          password: str = "s3cr3t"                  -> password: str = "********"
          {"password": "s3cr3t", 'token': 's3cr3t'} -> {"password": "********", 'token': '********'}
          os.getenv("DB_PASSWORD", "s3cr3t")        -> os.getenv("DB_PASSWORD", "********")
          process.env.DB_PASSWORD || 's3cr3t'       -> process.env.DB_PASSWORD || '********'
          CREATE LOGIN etl WITH PASSWORD = N's3cr3t' -> CREATE LOGIN etl WITH PASSWORD = N'********'
          ALTER USER etl PASSWORD 's3''cr3t'        -> ALTER USER etl PASSWORD '********'
          .setPassword("s3cr3t")                    -> .setPassword("********")
          password = "s3\\"cr3t"                    -> password = "********"
          run --token s3cr3t --port 80              -> run --token ******** --port 80
          run -Password s3cr3t                      -> run -Password ********
          run --password=s3cr3t                     -> run --password=********
          export CUSTOMER_PIN=99887                 -> export CUSTOMER_PIN=********
          CUSTOMER_PIN: "99887"                     -> CUSTOMER_PIN: "********"
          """)
  void aSecretIsMaskedByItsName(String text, String redacted) {
    assertEquals(redacted, redacted(text));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "password = \"${DB_PASSWORD}\"",
        "export PGPASSWORD=\"${DB_PASSWORD}\"",
        "password = read(\"etl\")",
        "connect(user, password, \"utf-8\")",
        "{\"name\": \"orders\", \"port\": 5432}",
        "The password's length has to be 'long enough'",
        "SELECT password FROM users WHERE id = 'x'",
        "password = \"no end",
      })
  void theRestStaysAsItIs(String text) {
    assertEquals(text, redacted(text));
  }

  @Test
  void aSecretOnMoreLinesKeepsThem() {
    assertEquals(
        "password = \"\"\"********\n********\"\"\"\nnext",
        redacted("password = \"\"\"first\nsecond\"\"\"\nnext"));
    String key = "-----BEGIN RSA PRIVATE KEY-----\nMIIEow\n-----END RSA PRIVATE KEY-----";
    assertEquals(
        "cat <<EOF\n********\n********\n********\nEOF", redacted("cat <<EOF\n" + key + "\nEOF"));
  }

  @Test
  void aLongTextIsReadOnce() {
    for (String part :
        List.of("password ", "password = \"", "password `", "a = \"b\" ", "-----BEGIN ", "x")) {
      String text = part.repeat(2_000_000 / part.length());
      assertTimeoutPreemptively(Duration.ofSeconds(20), () -> redacted(text), part);
    }
  }
}
