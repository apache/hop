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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.hop.templates.TemplateFixtures;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TemplateValidatorTest {

  @TempDir Path temp;

  private TemplateValidator.Result validate(Path folder) throws Exception {
    return TemplateValidator.validate(TemplateFixtures.read(folder));
  }

  private static boolean has(List<String> messages, String part) {
    return messages.stream().anyMatch(m -> m.contains(part));
  }

  @Test
  void aCompleteTemplateIsValid() throws Exception {
    TemplateValidator.Result result =
        validate(TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0"));
    assertTrue(result.isValid(), result.getErrors().toString());
    assertTrue(result.getWarnings().isEmpty(), result.getWarnings().toString());
  }

  @Test
  void findsUndeclaredVariables() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of("other.hpl", "<pipeline><a>${TARGET_TABLE}</a><b>${PROJECT_HOME}</b></pipeline>"));
    TemplateValidator.Result result = validate(temp);
    assertFalse(result.isValid());
    assertTrue(has(result.getErrors(), "TARGET_TABLE"), result.getErrors().toString());
    // An items template goes into a folder of the user's choice: ${PROJECT_HOME} is an error of
    // its own, not an undeclared variable.
    assertTrue(has(result.getErrors(), "uses ${PROJECT_HOME}"), result.getErrors().toString());
    assertFalse(has(result.getErrors(), "${PROJECT_HOME} is used but not declared"));
  }

  @Test
  void pipelineParametersNeedNoDeclaration() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "other.hpl",
            "<pipeline><parameters><parameter><name>RUN_DATE</name></parameter></parameters>"
                + "<a>${RUN_DATE}</a></pipeline>"));
    assertTrue(validate(temp).isValid());
  }

  @Test
  void findsPasswordsInClearText() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp, Map.of("metadata/rdbms/warehouse.json", "{\"name\":\"w\",\"password\":\"s3cret\"}"));
    TemplateValidator.Result result = validate(temp);
    assertFalse(result.isValid());
    assertTrue(has(result.getErrors(), "warehouse.json"), result.getErrors().toString());
  }

  @Test
  void findsEncryptedPasswords() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "other.hpl",
            "<pipeline><password>Encrypted 2be98afc86aa7f2e4cb79ce10</password></pipeline>",
            "metadata/rdbms/encrypted.json",
            "{\"name\":\"e\",\"password\":\"Encrypted ab98afc86aa7f2e4cb79ce10\"}"));
    TemplateValidator.Result result = validate(temp);
    assertFalse(result.isValid());
    assertTrue(
        has(result.getErrors(), "other.hpl: holds an encrypted"), result.getErrors().toString());
    assertTrue(
        has(result.getErrors(), "encrypted.json: holds an encrypted"),
        result.getErrors().toString());
  }

  @Test
  void anEmptyPasswordIsNoSecret() throws Exception {
    // Hop writes an empty password as "Encrypted " and nothing more
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "other.hpl",
            "<pipeline><password>Encrypted </password><proxy_password>Encrypted </proxy_password>"
                + "</pipeline>",
            "metadata/rdbms/empty.json",
            "{\"name\":\"e\",\"password\":\"Encrypted \",\"trustStorePassword\":\"\"}"));
    TemplateValidator.Result result = validate(temp);
    assertTrue(result.isValid(), result.getErrors().toString());
  }

  @Test
  void variablesTheTemplateSetsNeedNoDeclaration() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "set.hpl",
            "<pipeline><transform><name>set</name><type>SetVariable</type><fields><field>"
                + "<field_name>n</field_name><variable_name>COUNTER</variable_name></field>"
                + "</fields></transform></pipeline>",
            "set.hwf",
            "<workflow><actions><action><name>set</name><type>SET_VARIABLES</type><fields>"
                + "<field><variable_name>RUN_ID</variable_name></field></fields></action>"
                + "</actions></workflow>",
            "metadata/pipeline-run-configuration/direct.json",
            "{\"name\":\"direct\",\"configurationVariables\":[{\"name\":\"DATA_INPUT\","
                + "\"value\":\"in.txt\"}]}",
            "use.hpl",
            "<pipeline><a>${COUNTER}</a><b>${RUN_ID}</b><c>${DATA_INPUT}</c></pipeline>"));
    TemplateValidator.Result result = validate(temp);
    assertTrue(result.isValid(), result.getErrors().toString());
  }

  @Test
  void otherTransformsDontDeclareTheirVariableNames() throws Exception {
    // A transform that only reads a variable, such as Repeat's end condition, declares nothing
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "read.hwf",
            "<workflow><actions><action><name>repeat</name><type>Repeat</type>"
                + "<variable_name>END_LOOP</variable_name></action>"
                + "<action><name>use</name><type>DUMMY</type><a>${END_LOOP}</a></action>"
                + "</actions></workflow>",
            "metadata/rdbms/other.json",
            "{\"name\":\"o\",\"configurationVariables\":[{\"name\":\"HOST\"}],"
                + "\"hostname\":\"${HOST}\"}"));
    TemplateValidator.Result result = validate(temp);
    assertFalse(result.isValid());
    assertTrue(has(result.getErrors(), "${END_LOOP}"), result.getErrors().toString());
    assertTrue(has(result.getErrors(), "${HOST}"), result.getErrors().toString());
  }

  @Test
  void refusesASecretWithADefault() throws Exception {
    String descriptor =
        TemplateFixtures.itemsDescriptor("load-files", "1.0.0")
            .replace("    secret: true", "    secret: true\n    default: changeme");
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(temp, Map.of("template.yaml", descriptor));
    TemplateValidator.Result result = validate(temp);
    assertTrue(has(result.getErrors(), "DB_PASSWORD has a default"), result.getErrors().toString());
  }

  @Test
  void refusesProjectFilesAndVersionRangesInItems() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    String descriptor =
        TemplateFixtures.itemsDescriptor("load-files", "1.0.0")
            + """
            requires:
              plugins:
                - artifactId: hop-tech-mqtt
                  version: "[2.20.0,)"
            """;
    TemplateFixtures.write(temp, Map.of("template.yaml", descriptor, "project-config.json", "{}"));
    TemplateValidator.Result result = validate(temp);
    assertTrue(has(result.getErrors(), "project files"), result.getErrors().toString());
    assertTrue(has(result.getErrors(), "hop-tech-mqtt"), result.getErrors().toString());
  }

  @Test
  void warnsAboutUnusedVariablesAndAMissingLicence() throws Exception {
    TemplateFixtures.writeItemsTemplate(temp, "load-files", "1.0.0");
    TemplateFixtures.write(
        temp,
        Map.of(
            "template.yaml",
            TemplateFixtures.itemsDescriptor("load-files", "1.0.0")
                .replace("licence: Apache-2.0\n", ""),
            "load.hpl",
            "<pipeline/>"));
    TemplateValidator.Result result = validate(temp);
    assertTrue(result.isValid(), result.getErrors().toString());
    assertTrue(has(result.getWarnings(), "licence"));
    assertTrue(has(result.getWarnings(), "SOURCE_FOLDER is declared but not used"));
  }

  @Test
  void checksTheId() {
    assertTrue(TemplateValidator.isValidId("load-files.v2_x"));
    assertFalse(TemplateValidator.isValidId("Load files"));
    assertFalse(TemplateValidator.isValidId("../x"));
    assertFalse(TemplateValidator.isValidId("-x"));
  }
}
