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

package org.apache.hop.metadata.serializer.json;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.occupation.Occupation;
import org.apache.hop.metadata.serializer.json.person.Address;
import org.apache.hop.metadata.serializer.json.person.City;
import org.apache.hop.metadata.serializer.json.person.interest.Cooking;
import org.apache.hop.metadata.serializer.json.person.interest.IInterest;
import org.apache.hop.metadata.serializer.json.person.interest.Music;
import org.apache.hop.metadata.serializer.json.person.interest.Running;
import org.apache.hop.metadata.serializer.json.schema.SchemaSubject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JsonMetadataSchemaTest {

  private static final JsonMetadataSchema.IObjectTypes INTERESTS =
      type ->
          IInterest.class.equals(type)
              ? Map.of("cooking", Cooking.class, "music", Music.class, "running", Running.class)
              : Map.of();

  @TempDir Path folder;

  @HopMetadata(key = "ribbon-settings", name = "Ribbon settings")
  public static class RibbonSettings extends HopMetadataBase implements IHopMetadata {
    @HopMetadataProperty(key = "width", jsonNonIntegerKey = "width_expression")
    private String width;
  }

  @Test
  void schemaAcceptsLegacyNumbersAndExposesTheAlternateExpressionKey() throws HopException {
    final var schema = JsonMetadataSchema.of(RibbonSettings.class);
    assertTrue(fieldNames(schema.get("properties")).contains("width_expression"));
    assertEquals(List.of(), messages(schema, "{\"width\": 42}"));
    assertEquals(List.of(), messages(schema, "{\"width\": \"42\"}"));
    assertEquals(List.of(), messages(schema, "{\"width_expression\": \"${RIBBON_WIDTH}\"}"));
    assertFalse(messages(schema, "{\"width\": {}}").isEmpty());
    assertFalse(messages(schema, "{\"width_expression\": []}").isEmpty());
  }

  @Test
  void carriesTheTypeAndEveryPropertyKeyDescriptionAndPasswordFlag() throws HopException {
    ObjectNode schema = JsonMetadataSchema.of(SchemaSubject.class, INTERESTS);

    assertEquals(JsonMetadataSchema.DIALECT, schema.get("$schema").asText());
    assertEquals("Schema subject", schema.get("title").asText());
    assertEquals("Has a property of every kind", schema.get("description").asText());
    JsonNode metadata = schema.get(JsonMetadataSchema.METADATA);
    assertEquals("schema-subject", metadata.get("key").asText());
    assertEquals("SchemaSubject", metadata.get("legacyKeys").get(0).asText());
    assertEquals("Testing", metadata.get("category").asText());
    assertEquals("/metadata-types/schema-subject.html", metadata.get("documentationUrl").asText());

    JsonNode properties = schema.get("properties");
    assertEquals(
        Set.of(
            "server_host",
            "password",
            "port",
            "timeout",
            "active",
            "verbose",
            "unit",
            "created",
            "options",
            "tags",
            "address",
            "addresses",
            "occupation",
            "pastOccupations",
            "interest",
            "connection",
            "name",
            "virtualPath"),
        fieldNames(properties));
    assertEquals(
        "The host to connect to", properties.get("server_host").get("description").asText());
    assertTrue(properties.get("password").get(JsonMetadataSchema.PASSWORD).asBoolean());
    assertEquals(
        "The password of the account", properties.get("password").get("description").asText());
    assertFalse(properties.get("server_host").has(JsonMetadataSchema.PASSWORD));
    assertEquals(
        "RDBMS_CONNECTION",
        properties.get("connection").get(JsonMetadataSchema.PROPERTY_TYPE).asText());
    assertEquals(
        "occupation",
        properties.get("occupation").get(JsonMetadataSchema.METADATA_REFERENCE).asText());
    assertEquals(
        "occupation",
        properties
            .get("pastOccupations")
            .get("anyOf")
            .get(0)
            .get("items")
            .get(JsonMetadataSchema.METADATA_REFERENCE)
            .asText());
  }

  @Test
  void aSerializedObjectValidates() throws Exception {
    JsonMetadataProvider provider = provider();
    Occupation occupation = new Occupation("Baker", "Bakes bread", 2001);
    provider.getSerializer(Occupation.class).save(occupation);

    SchemaSubject subject = new SchemaSubject();
    subject.setName("full");
    subject.setHostname("db.example.com");
    subject.setPassword("secret");
    subject.setPort(5432);
    subject.setTimeout(30L);
    subject.setActive(true);
    subject.setVerbose(Boolean.FALSE);
    subject.setUnit(SchemaSubject.Unit.MINUTES);
    subject.setCreated(new Date());
    subject.getOptions().put("ssl", "true");
    subject.getTags().add("nightly");
    subject.setAddress(new Address("Main street", "1", new City("1000", "Brussels")));
    subject.getAddresses().add(new Address("Side street", "2", new City("2000", "Antwerp")));
    subject.setOccupation(occupation);
    subject.getPastOccupations().add(occupation);
    subject.setInterest(new Music("Jazz", "Late at night"));
    subject.setConnection("warehouse");
    ObjectNode schema = JsonMetadataSchema.of(SchemaSubject.class, INTERESTS);

    String json = save(provider, subject);
    assertTrue(json.contains("\"music\""), json);
    assertEquals(List.of(), messages(schema, json));

    // A new object: nulls and empty lists
    SchemaSubject empty = new SchemaSubject();
    empty.setName("empty");
    assertEquals(List.of(), messages(schema, save(provider, empty)));
  }

  @Test
  void aValueTheParserCantReadDoesntValidate() throws HopException {
    ObjectNode schema = JsonMetadataSchema.of(SchemaSubject.class, INTERESTS);

    assertFalse(messages(schema, "{\"port\": \"eighty\"}").isEmpty());
    assertFalse(messages(schema, "{\"unit\": \"HOURS\"}").isEmpty());
    assertFalse(messages(schema, "{\"created\": \"2026-12-19\"}").isEmpty());
    assertFalse(messages(schema, "{\"interest\": {\"knitting\": {}}}").isEmpty());
    assertFalse(messages(schema, "{\"interest\": {\"music\": {}, \"cooking\": {}}}").isEmpty());
    assertFalse(messages(schema, "{\"occupation\": {\"name\": \"Baker\"}}").isEmpty());
    // Saved files leave nulls out, but the parser writes and reads them
    assertEquals(
        List.of(),
        messages(
            schema,
            "{\"address\": null, \"interest\": null, \"created\": null, \"unit\": null,"
                + " \"tags\": null, \"occupation\": null}"));
    assertFalse(messages(schema, "{\"port\": null}").isEmpty());
    // Unknown keys are skipped by the parser, so they are allowed
    assertEquals(List.of(), messages(schema, "{\"retired\": true}"));
    // A list stored as JSON text, as storeListAsJsonString writes it, or as the array itself
    assertEquals(List.of(), messages(schema, "{\"addresses\": \"[]\"}"));
    assertEquals(List.of(), messages(schema, "{\"addresses\": [{\"street\": \"Main\"}]}"));
  }

  @Test
  void anObjectWhoseClassesArentKnownIsAnyObjectUnderOneId() throws HopException {
    ObjectNode schema = JsonMetadataSchema.of(SchemaSubject.class, type -> Map.of());

    JsonNode interest = schema.get("properties").get("interest").get("anyOf").get(0);
    assertFalse(interest.has("oneOf"));
    assertEquals(List.of(), messages(schema, "{\"interest\": {\"knitting\": {}}}"));
    assertFalse(messages(schema, "{\"interest\": {}}").isEmpty());
    assertFalse(messages(schema, "{\"interest\": {\"knitting\": {}, \"baking\": {}}}").isEmpty());
  }

  @Test
  void aClassWithoutHopMetadataIsRefused() {
    assertThrows(HopException.class, () -> JsonMetadataSchema.of(NotMetadata.class, INTERESTS));
  }

  /** Implements the interface, but lacks the annotation. */
  public static class NotMetadata extends HopMetadataBase implements IHopMetadata {}

  private JsonMetadataProvider provider() {
    return new JsonMetadataProvider(
        new HopTwoWayPasswordEncoder(), folder.toString(), Variables.getADefaultVariableSpace());
  }

  private String save(JsonMetadataProvider provider, SchemaSubject subject) throws Exception {
    provider.getSerializer(SchemaSubject.class).save(subject);
    return Files.readString(
        folder.resolve("schema-subject").resolve(subject.getName() + ".json"), UTF_8);
  }

  static List<String> messages(JsonNode schema, String json) {
    List<String> messages = new ArrayList<>();
    for (Error error :
        SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
            .getSchema(schema)
            .validate(json, InputFormat.JSON)) {
      messages.add(error.toString());
    }
    return messages;
  }

  private static Set<String> fieldNames(JsonNode node) {
    Set<String> names = new HashSet<>();
    node.fieldNames().forEachRemaining(names::add);
    return names;
  }
}
