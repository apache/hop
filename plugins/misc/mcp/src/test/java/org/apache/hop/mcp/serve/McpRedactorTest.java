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
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.HarvestNode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;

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
  void aChangedSecretShowsAsChangedInADiff() {
    String diff =
        """
        --- a/load.hpl
        +++ b/load.hpl
        @@ -1,6 +1,7 @@
           <transform>
        -    <password>old</password>
        -    <rows>10</rows>
        +    <password>new</password>
        +    <rows>20</rows>
             <user>%s</user>
        -    <proxy_password>same</proxy_password>
        +    <proxy_password>same</proxy_password>
        +    <token>added</token>
           </transform>
        """
            .formatted(Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword("hunter2"));

    String served = DEFAULT.redactDiff(diff);

    assertTrue(served.startsWith("--- a/load.hpl\n+++ b/load.hpl\n@@ -1,6 +1,7 @@\n"), served);
    assertTrue(served.contains("-    <password>[redacted]</password>\n"), served);
    assertTrue(served.contains("+    <password>[redacted, changed]</password>\n"), served);
    assertTrue(served.contains("+    <rows>20</rows>\n"), served);
    assertTrue(served.contains("     <user>[redacted]</user>\n"), served);
    // A line removed and added as it was, and a secret that is new, are not changed ones
    assertTrue(served.contains("+    <proxy_password>[redacted]</proxy_password>\n"), served);
    assertTrue(served.contains("+    <token>[redacted]</token>\n"), served);
    assertFalse(served.contains("old") || served.contains("new<") || served.contains("added"));
    assertTrue(served.endsWith("  </transform>\n"), served);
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
          <secretKey>first line
        plain line</secretKey>
          <tokens>
          </tokens>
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
    assertTrue(redacted.contains("<secretKey>[redacted]</secretKey>"), redacted);
    assertTrue(redacted.contains("<tokens>\n  </tokens>"), redacted);
    assertFalse(redacted.contains("hunter2") || redacted.contains("plain"), redacted);
    assertNull(DEFAULT.redactXml(null));
  }

  /** When each {@code <} was followed up to the next {@code >}, this text took minutes. */
  @Test
  @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  void textThatOnlyLooksLikeXmlIsReadOnce() {
    String text = "a <b and ".repeat(100_000);
    assertEquals(
        text + "<password type=\"x\">" + McpRedactor.REDACTED + "</password>",
        DEFAULT.redactXml(text + "<password type=\"x\">tiger</password>"));
    String unfinished = "<password>" + "no end\n".repeat(100_000);
    assertEquals(unfinished, DEFAULT.redactXml(unfinished));
  }

  @Test
  void placeholdersAreCountedInAnyCaseAndInEncodedPasswords() {
    String xml =
        "<transform><sql>-- [REDACTED]</sql><password>"
            + Encr.encryptPasswordIfNotUsingVariables(McpRedactor.REDACTED_CHANGED)
            + "</password><token>"
            + Encr.encryptPasswordIfNotUsingVariables("hunter2")
            + "</token></transform>";

    assertEquals(2, DEFAULT.placeholders(xml));
    assertEquals(0, DEFAULT.placeholders("<sql>select 'redacted'</sql>"));
  }

  /** As a log and a script show it, which can be copied into a change just as well. */
  @Test
  void theAsterisksOfASecretCountAndThoseOfACommentDoNot() {
    assertEquals(
        3,
        DEFAULT.placeholders(
            "<url>https://********@host/********/x</url><password>********</password>"));
    assertEquals(
        0,
        DEFAULT.placeholders(
            "<sql>/********/\n/******** all orders\n ********/\nselect 1 -- *********</sql>"));
  }

  @Test
  void comparablePasswordsDifferOnlyWhenThePasswordsDo() {
    String hunter2 = Encr.encryptPasswordIfNotUsingVariables("hunter2");
    String xml = "<password>" + hunter2 + "</password>";

    assertEquals(xml, DEFAULT.comparable(xml));
    assertFalse(
        DEFAULT
            .comparable(xml)
            .equals(
                DEFAULT.comparable(
                    "<password>"
                        + Encr.encryptPasswordIfNotUsingVariables("hunter3")
                        + "</password>")));
    assertEquals("<sql>select 1</sql>", DEFAULT.comparable("<sql>select 1</sql>"));
    // Text that only starts like an encoded password stays as it is
    String data = "<description>Encrypted data</description>";
    assertEquals(data, DEFAULT.comparable(data));
    assertFalse(
        DEFAULT
            .comparable(data)
            .equals(DEFAULT.comparable("<description>Encrypted text</description>")));
    assertEquals(1, DEFAULT.placeholders("<description>Encrypted data, " + McpRedactor.REDACTED));
  }

  @Test
  void jsonValuesAreRedactedByKeyUnlessTheyOnlyReferToVariables() {
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    String json =
        """
        {
          "name": "warehouse",
          "password": "secret",
          "sshTunnelPassword": "${SSH_PASSWORD}",
          "accessToken": "#{vault:db:token}",
          "secretKey": "abc\\"def",
          "username": "Encrypted 2be98afc86aa7f2e4cb79ce10df90acde",
          "port": 5432
        }""";
    String redacted = redactor.redactJson(json);
    assertTrue(redacted.contains("\"name\": \"warehouse\""), redacted);
    assertTrue(redacted.contains("\"password\": \"[redacted]\""), redacted);
    assertTrue(redacted.contains("\"sshTunnelPassword\": \"${SSH_PASSWORD}\""), redacted);
    assertTrue(redacted.contains("\"accessToken\": \"#{vault:db:token}\""), redacted);
    assertTrue(redacted.contains("\"secretKey\": \"[redacted]\","), redacted);
    assertTrue(redacted.contains("\"username\": \"[redacted]\""), redacted);
    assertTrue(redacted.contains("\"port\": 5432"), redacted);
    assertFalse(redacted.contains("secret\""), redacted);

    String diff = "--- /dev/null\n+++ b/x.json\n@@ -0,0 +1,2 @@\n+{\n+  \"password\": \"secret\"\n";
    assertEquals(
        "--- /dev/null\n+++ b/x.json\n@@ -0,0 +1,2 @@\n+{\n+  \"password\": \"[redacted]\"\n",
        redactor.redactJsonDiff(diff));
  }

  @Test
  void onlyVariablesMeansNoTextOfItsOwn() {
    assertTrue(McpRedactor.isOnlyVariables("${A}"));
    assertTrue(McpRedactor.isOnlyVariables("${A}${B}"));
    assertTrue(McpRedactor.isOnlyVariables("%%A%%"));
    assertTrue(McpRedactor.isOnlyVariables("#{vault:path/${ENV}:key}"));
    assertFalse(McpRedactor.isOnlyVariables(""));
    assertFalse(McpRedactor.isOnlyVariables(null));
    assertFalse(McpRedactor.isOnlyVariables("x${A}"));
    assertFalse(McpRedactor.isOnlyVariables("${A} "));
    assertFalse(McpRedactor.isOnlyVariables("${}"));
    assertFalse(McpRedactor.isOnlyVariables("secret"));
  }

  @Test
  void checksRunWithoutTheVariablesThatHoldSecrets() {
    IVariables variables = new Variables();
    variables.setVariable("WAREHOUSE_PASSWORD", "ItSup3rS3cretPassword");
    variables.setVariable("API_Token", "t0ken");
    variables.setVariable("WAREHOUSE", "dwh");

    IVariables checked = DEFAULT.checkVariables(variables);
    assertEquals("${WAREHOUSE_PASSWORD}", checked.resolve("${WAREHOUSE_PASSWORD}"));
    assertEquals("%%API_Token%%", checked.resolve("%%API_Token%%"));
    assertEquals("dwh", checked.resolve("${WAREHOUSE}"));
    assertEquals("dwh/x", checked.resolve("%%WAREHOUSE%%/x"));
    assertEquals("#{vault:db:password}", checked.resolve("#{vault:db:password}"));
    // The project's own variables keep them
    assertEquals("ItSup3rS3cretPassword", variables.getVariable("WAREHOUSE_PASSWORD"));
  }
}
