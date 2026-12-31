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
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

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

  /** When each {@code <} was followed up to the next {@code >}, this text took minutes. */
  @Test
  @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = ThreadMode.SEPARATE_THREAD)
  void textThatOnlyLooksLikeXmlIsReadOnce() {
    String text = "a <b and ".repeat(100_000);
    assertEquals(
        text + "<password type=\"x\">" + McpRedactor.REDACTED + "</password>",
        DEFAULT.redactXml(text + "<password type=\"x\">tiger</password>"));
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

  /** The JSON of an object with one property, as Hop writes it: Gson escapes = and &. */
  private static String json(String key, String value) {
    JsonObject object = new JsonObject();
    object.addProperty(key, value);
    return new GsonBuilder().setPrettyPrinting().create().toJson(object);
  }

  /** What a client reads for a property that no pattern matches. */
  private static String served(String value) throws Exception {
    return new ObjectMapper()
        .readTree(DEFAULT.redactJson(json("manualUrl", value)))
        .path("manualUrl")
        .asText();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      textBlock =
          """
          jdbc:postgresql://db/sales?user=me&password=s3cr3t&ssl=true | jdbc:postgresql://db/sales?user=me&password=[redacted]&ssl=true
          jdbc:mysql://me:s3cr3t@db:3306/sales                        | jdbc:mysql://[redacted]@db:3306/sales
          jdbc:mysql://me:s3@cr3t@db:3306/sales                       | jdbc:mysql://[redacted]@db:3306/sales
          jdbc:mysql://me:s3 cr3t@db:3306/sales                       | jdbc:mysql://[redacted]@db:3306/sales
          jdbc:mysql://me:s3/c?r#cr3t@db:3306/sales                   | jdbc:mysql://[redacted]@db:3306/sales
          jdbc:sqlserver://db:1433;databaseName=x;user=me@corp;password=s3cr3t;encrypt=true | jdbc:sqlserver://db:1433;databaseName=x;user=me@corp;password=[redacted];encrypt=true
          jdbc:sqlserver://db;user=me;password={s3;cr3t};encrypt=true | jdbc:sqlserver://db;user=me;password=[redacted];encrypt=true
          jdbc:databricks://host:443/default;AuthMech=3;UID=token;PWD=s3cr3t | jdbc:databricks://host:443/default;AuthMech=3;UID=token;PWD=[redacted]
          jdbc:snowflake://acc.example.com/?user=me&private_key_pwd=s3cr3t  | jdbc:snowflake://acc.example.com/?user=me&private_key_pwd=[redacted]
          jdbc:oracle:thin:scott/s3cr3t@//db:1521/sales               | jdbc:oracle:thin:[redacted]@//db:1521/sales
          jdbc:oracle:thin:scott/"s3 @/cr3t"@db:1521:sales              | jdbc:oracle:thin:[redacted]@db:1521:sales
          host=db user=me password=s3 cr3t                            | host=db user=me password=[redacted]
          Module required username="me" password="s3;cr3t" debug="N"; | Module required username="me" password=[redacted] debug="N";
          host=db password='s3 cr3t' user=me                          | host=db password=[redacted] user=me
          host=db password="s3;cr3t                                   | host=db password=[redacted]
          mongodb+srv://me:s3cr3t@cluster.example.com/?retryWrites=true | mongodb+srv://[redacted]@cluster.example.com/?retryWrites=true
          https://ghp_s3cr3t@github.com/acme/repo                     | https://[redacted]@github.com/acme/repo
          Authorization: Bearer s3cr3t-token                          | Authorization: Bearer [redacted]
          Authorization: Basic bWU6czNjcjN0                           | Authorization: Basic [redacted]
          authorization: basic bWU6Y29ycmVjdA==                       | authorization: basic [redacted]
          """)
  void credentialsInOtherTextsAreRedactedAsAWhole(String value, String expected) throws Exception {
    String served = served(value);
    assertEquals(expected, served);
    assertFalse(served.contains("s3") || served.contains("cr3t"), served);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:postgresql://db/sales?user=${DB_USER}&password=${DB_PASSWORD}",
        "jdbc:postgresql://db/sales?password=#{vault:db/${ENV}:password}&ssl=true",
        "jdbc:mysql://${DB_USER}:${DB_PASSWORD}@db:3306/sales",
        "jdbc:mysql://me:%%DB_PASSWORD%%@db:3306/sales",
        "jdbc:oracle:thin:${DB_USER}/${DB_PASSWORD}@//db:1521/sales",
        "jdbc:oracle:thin:@//db:1521/sales",
        "https://api.example.com:8443/users/me@example.com?page=1",
        "https://api.example.com:${PORT}/users/me@example.com",
        "jdbc:postgresql://db/sales?password=&ssl=true",
        "Module required username=\"me\" password=\"${DB_PASSWORD}\" token='';",
        "SELECT name FROM orders WHERE key='17'",
        "Authorization: Bearer ${TOKEN}",
        "sales@example.com, key performance indicators = 3",
        "Basic connection to the warehouse",
        "Basic Authentication is off",
        "/data/sales.db"
      })
  void aTextWithoutASecretOfItsOwnStaysAsItIsWritten(String value) throws Exception {
    assertEquals(value, served(value));
    // Down to how Hop escapes it, so that a diff shows the line of the file
    String json = json("manualUrl", value);
    assertEquals(json, DEFAULT.redactJson(json));
  }

  @Test
  void theSecretsOfATypeAreRedactedWhateverTheyAreCalled() {
    String json =
        """
        {
          "apiKey": "s3cr3t",
          "empty": "Encrypted ",
          "blank": "",
          "variable": "${API_KEY}",
          "partly": "s3cr3t${API_KEY}",
          "urls": [
            "https://me:s3cr3t@a.example.com",
            "https://b.example.com"
          ],
          "jumpHosts": "[{\\"host\\":\\"jump\\",\\"apiKey\\":\\"s3cr3t\\",\\"url\\":\\"https://me:s3cr3t@c\\"}]"
        }""";
    String redacted =
        DEFAULT.redactJson(
            json, Set.of("apiKey", "empty", "blank", "variable", "partly")::contains);

    assertEquals(
        """
        {
          "apiKey": "[redacted]",
          "empty": "",
          "blank": "",
          "variable": "${API_KEY}",
          "partly": "[redacted]",
          "urls": [
            "https://[redacted]@a.example.com",
            "https://b.example.com"
          ],
          "jumpHosts": "[{\\"host\\":\\"jump\\",\\"apiKey\\":\\"[redacted]\\",\\"url\\":\\"https://[redacted]@c\\"}]"
        }""",
        redacted);
  }

  @Test
  void aValueWithTheNameOfASecretNextToItIsRedacted() {
    String json =
        """
        {
          "name": "local",
          "configurationVariables": [
            {
              "name": "DB_PASSWORD",
              "value": "s3cr3t",
              "description": "Of the {warehouse}"
            },
            {
              "value": "s3cr3t",
              "key": "spark.hadoop.fs.s3a.secret.key"
            },
            {
              "name": "API_TOKEN",
              "value": "${TOKEN}"
            },
            {
              "name": "X-Api-Key",
              "value": ""
            },
            {
              "name": "LOG_LEVEL",
              "value": "Basic"
            }
          ],
          "values": [
            {
              "value": "no name"
            }
          ],
          "text": "[{\\"name\\":\\"DB_PASSWORD\\",\\"value\\":\\"s3cr3t\\"},{\\"name\\":\\"A\\",\\"value\\":\\"b\\"}]"
        }""";
    assertEquals(json.replace("s3cr3t", "[redacted]"), DEFAULT.redactJson(json));

    // A pattern of the configuration tells one, too
    json = "{\"name\": \"CLAVE_DB\", \"value\": \"s3cr3t\"}";
    assertEquals(json, DEFAULT.redactJson(json));
    assertEquals(json.replace("s3cr3t", "[redacted]"), new McpRedactor("*CLAVE*").redactJson(json));
  }

  @Test
  void aValueInADiffIsRedactedByTheNameNextToIt() {
    String diff =
        """
        --- a/local.json
        +++ b/local.json
        @@ -3,17 +3,17 @@
             {
               "name": "DB_PASSWORD",
        -      "value": "s3cr3t-old",
        +      "value": "s3cr3t-new",
               "description": ""
             },
             {
        -      "name": "LEVEL",
        +      "name": "API_TOKEN",
               "value": "s3cr3t-level",
               "description": ""
             },
             {
               "name": "LOG_LEVEL",
        -      "value": "Basic"
        +      "value": "Detailed"
             }
        """;
    assertEquals(
        """
        --- a/local.json
        +++ b/local.json
        @@ -3,17 +3,17 @@
             {
               "name": "DB_PASSWORD",
        -      "value": "[redacted]",
        +      "value": "[redacted, changed]",
               "description": ""
             },
             {
        -      "name": "LEVEL",
        +      "name": "API_TOKEN",
               "value": "[redacted]",
               "description": ""
             },
             {
               "name": "LOG_LEVEL",
        -      "value": "Basic"
        +      "value": "Detailed"
             }
        """,
        DEFAULT.redactJsonDiff(diff));
  }

  @Test
  void aValueInADiffIsRedactedWhenItsNameIsLeftOut() {
    // The hunks start after the name of a variable, and end before one
    String diff =
        """
        --- a/local.json
        +++ b/local.json
        @@ -5,7 +5,7 @@
               "value": "s3cr3t",
             },
             {
        -      "name": "LEVEL",
        +      "name": "LOG_LEVEL",
               "value": "Basic",
               "description": ""
             },
        @@ -45,7 +45,7 @@
               "description": "",
               "value": "Basic",
               "name": "LOG_LEVEL"
        -    },
        +    }, {},
             {
               "description": "",
               "value": "s3cr3t",
        """;
    assertEquals(diff.replace("s3cr3t", "[redacted]"), DEFAULT.redactJsonDiff(diff));
  }

  @Test
  void aChangedCredentialInAUrlShowsAsChanged() {
    String diff =
        """
        --- a/x.json
        +++ b/x.json
        @@ -1,3 +1,3 @@
         {
        -  "manualUrl": "jdbc:postgresql://db/sales?password=old-s3cr3t"
        +  "manualUrl": "jdbc:postgresql://db/sales?password=new-s3cr3t"
         }
        """;
    assertEquals(
        """
        --- a/x.json
        +++ b/x.json
        @@ -1,3 +1,3 @@
         {
        -  "manualUrl": "jdbc:postgresql://db/sales?password=[redacted]"
        +  "manualUrl": "jdbc:postgresql://db/sales?password=[redacted, changed]"
         }
        """,
        DEFAULT.redactJsonDiff(diff));
  }

  @Test
  void redactingALongTextTakesNoTimeToSpeakOf() {
    String word = "a".repeat(200_000);
    for (String text :
        List.of(word, "://" + word, "jdbc:oracle:thin:" + word, "\"".repeat(100_000), "=" + word)) {
      String json = json("manualUrl", text);
      assertTimeoutPreemptively(Duration.ofSeconds(20), () -> DEFAULT.redactJson(json));
    }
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
