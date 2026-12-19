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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.HarvestNode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class McpRedactorTest {

  private static final McpRedactor DEFAULT =
      new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @Test
  void patternsMatchWholeNamesIgnoringCase() {
    assertTrue(DEFAULT.matches("DB_PASSWORD"));
    assertTrue(DEFAULT.matches("db_password_old"));
    assertTrue(DEFAULT.matches("apiToken"));
    assertTrue(DEFAULT.matches("The secret is out"));
    assertFalse(DEFAULT.matches("DB_USER"));
    assertFalse(DEFAULT.matches(null));

    McpRedactor exact = new McpRedactor(" KEY?, a.b ,,");
    assertTrue(exact.matches("key1"));
    assertFalse(exact.matches("key12"));
    assertFalse(exact.matches("MY_KEY1"));
    // Only * and ? are wildcards
    assertTrue(exact.matches("A.B"));
    assertFalse(exact.matches("axb"));
  }

  @Test
  void aVariableWithASecretNameKeepsOnlyItsName() {
    HarvestNode variable =
        new HarvestNode(
            "variable:p:DB_PASSWORD",
            "p",
            "variable",
            "DB_PASSWORD",
            "s",
            Map.of("definedIn", "project"),
            "The password is hunter2");

    HarvestNode served = DEFAULT.redact(variable);

    assertEquals("variable:p:DB_PASSWORD", served.id());
    assertEquals("DB_PASSWORD", served.name());
    assertEquals("variable", served.label());
    assertEquals(McpRedactor.REDACTED, served.textContent());
    assertEquals(Map.of("definedIn", McpRedactor.REDACTED), served.properties());
  }

  @Test
  void propertiesAndDescriptionsAreRedactedOnTheirOwn() {
    // As a password is written to a file
    String encoded = Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword("hunter2");
    HarvestNode node =
        new HarvestNode(
            "metadata:p:rdbms/db",
            "p",
            "metadata",
            "db",
            "s",
            Map.of(
                "accessToken", "abc",
                "note", "token in here",
                "pluginId", "MYSQL",
                "old", "was " + encoded + " before"),
            "Connects with " + encoded);

    HarvestNode served = DEFAULT.redact(node);

    assertEquals(McpRedactor.REDACTED, served.properties().get("accessToken"));
    assertEquals(McpRedactor.REDACTED, served.properties().get("note"));
    assertEquals("MYSQL", served.properties().get("pluginId"));
    assertEquals("was [redacted] before", served.properties().get("old"));
    assertEquals("Connects with [redacted]", served.textContent());
    assertNull(DEFAULT.redact((String) null));
  }

  @Test
  void encodedPasswordsAreRedactedWithoutPatterns() {
    McpRedactor none = new McpRedactor("");
    assertFalse(none.matches("DB_PASSWORD"));
    assertEquals(
        "x [redacted] y",
        none.redact("x " + Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword("secret") + " y"));
    assertEquals("Encrypted", none.redact("Encrypted"));
  }

  @Test
  void xmlElementsWithASecretNameAreRedacted() {
    String encoded = Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword("hunter2");
    String xml =
        """
        <transform>
          <name>password reset</name>
          <password>plain</password>
          <proxy_password attr="1">%s</proxy_password>
          <apiToken/>
          <sql>SELECT '%s'</sql>
          <multi>line one
        line two</multi>
        </transform>
        """
            .formatted(encoded, encoded);

    String redacted = DEFAULT.redactXml(xml);

    assertTrue(redacted.contains("<name>password reset</name>"), redacted);
    assertTrue(redacted.contains("<password>[redacted]</password>"), redacted);
    assertTrue(
        redacted.contains("<proxy_password attr=\"1\">[redacted]</proxy_password>"), redacted);
    assertTrue(redacted.contains("<apiToken/>"), redacted);
    assertTrue(redacted.contains("<sql>SELECT '[redacted]'</sql>"), redacted);
    assertTrue(redacted.contains("<multi>line one\nline two</multi>"), redacted);
    assertFalse(redacted.contains("hunter2") || redacted.contains("plain"), redacted);
    assertNull(DEFAULT.redactXml(null));
  }
}
