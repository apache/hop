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

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolFinding;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.CredentialRedactor;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.json.JsonMetadataSchema;
import org.apache.hop.metadata.serializer.json.JsonMetadataSerializer;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker.StringProperty;
import org.apache.hop.metadata.util.HopMetadataUtil;
import org.apache.hop.metadata.validation.ReferencedMetadataChecker;

/**
 * Metadata objects of any type, from the JSON schemas of their types: {@code get_metadata_schema}
 * in the read scope lists the types and gives the schema of one, {@code propose_metadata_object} in
 * the propose scope checks a new object and keeps it as a proposal, and applying the proposal saves
 * the object as Hop GUI does.
 *
 * <p>A new object goes in the metadata folder of the active project, under its type's key: the
 * caller gives the type and the object, never a folder or a file. A password, or another secret
 * that Hop GUI hides, only takes a variable expression, such as {@code ${DB_PASSWORD}}, so that no
 * secret passes through the model. {@link McpMetadataChanges} changes the objects there are.
 */
final class McpMetadataTools {
  static final String GET_METADATA_SCHEMA = "get_metadata_schema";
  static final String PROPOSE_METADATA_OBJECT = "propose_metadata_object";

  private static final String TYPE = "type";
  private static final String OBJECT = "object";
  private static final int MAX_PROBLEMS = 20;
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private McpMetadataTools() {}

  // ---------------------------------------------------------------------------------------------
  // Read scope
  // ---------------------------------------------------------------------------------------------

  /** What get_metadata_schema does, for the agent. */
  static final String SCHEMA_DESCRIPTION =
      "Without 'type': list the metadata types of this Hop installation, such as rdbms for"
          + " database connections, with their key, name, description and category. With"
          + " 'type': the JSON schema (draft 2020-12) of the objects of that type, as Hop stores"
          + " them in the project's metadata folder. x-hop-password marks a password,"
          + " x-hop-secret another secret,"
          + " x-hop-metadata-reference a property that names another metadata object, and"
          + " x-hop-metadata the type itself. A property such as {\"POSTGRESQL\": {...}} is"
          + " written with one key: the id of the plugin it uses.";

  static final String SCHEMA_INPUT =
      """
      {"type": "object",
       "properties": {
         "type": {"type": "string",
           "description": "The key of a metadata type, such as rdbms; leave it out to list them"}}}
      """;

  static Object getMetadataSchema(
      Map<String, Object> arguments, IHopMetadataProvider metadataProvider) throws HopException {
    Object type = arguments.get(TYPE);
    if (type == null || StringUtils.isBlank(type.toString())) {
      List<Map<String, Object>> types = new ArrayList<>();
      for (Class<IHopMetadata> metadataClass : metadataClasses(metadataProvider)) {
        types.add(summary(metadataClass));
      }
      Map<String, Object> result = new LinkedHashMap<>();
      result.put("types", types);
      return result;
    }
    return JsonMetadataSchema.of(metadataClass(metadataProvider, type.toString()));
  }

  private static Map<String, Object> summary(Class<IHopMetadata> metadataClass) {
    HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("key", annotation.key());
    summary.put("name", TranslateUtil.translate(annotation.name(), metadataClass));
    putIfNotEmpty(
        summary, "description", TranslateUtil.translate(annotation.description(), metadataClass));
    putIfNotEmpty(
        summary, "category", TranslateUtil.translate(annotation.category(), metadataClass));
    if (annotation.deprecated()) {
      summary.put("deprecated", true);
    }
    return summary;
  }

  /** The metadata types, by key. */
  private static List<Class<IHopMetadata>> metadataClasses(IHopMetadataProvider metadataProvider) {
    List<Class<IHopMetadata>> classes = new ArrayList<>();
    for (Class<IHopMetadata> metadataClass : metadataProvider.getMetadataClasses()) {
      if (metadataClass.getAnnotation(HopMetadata.class) != null) {
        classes.add(metadataClass);
      }
    }
    classes.sort(Comparator.comparing(c -> c.getAnnotation(HopMetadata.class).key()));
    return classes;
  }

  /** The metadata type with this key, or with this legacy key. */
  static Class<IHopMetadata> metadataClass(IHopMetadataProvider metadataProvider, String key) {
    String trimmed = key.trim();
    for (Class<IHopMetadata> metadataClass : metadataClasses(metadataProvider)) {
      if (HopMetadataUtil.matchesKey(metadataClass.getAnnotation(HopMetadata.class), trimmed)) {
        return metadataClass;
      }
    }
    throw new IllegalArgumentException(
        "There is no metadata type '"
            + key
            + "': "
            + GET_METADATA_SCHEMA
            + " without 'type' lists them");
  }

  /**
   * The keys that hold a secret in the JSON of a type's objects, whatever they are called.
   *
   * @param type the key of the metadata type
   */
  static Predicate<String> secretKeys(IHopMetadataProvider metadataProvider, String type) {
    try {
      return secretKeys(JsonMetadataSchema.of(metadataClass(metadataProvider, type)));
    } catch (HopException | IllegalArgumentException e) {
      // Without the type only its name can tell what a key holds
      return CredentialRedactor::isSensitiveName;
    }
  }

  /**
   * The keys that hold a secret in the objects a schema describes: the passwords and other secrets
   * of the type, such as {@code apiKey}, and of the keys it leaves free, such as the options of a
   * JDBC driver, those with the name of one, such as {@code PWD}.
   */
  static Predicate<String> secretKeys(JsonNode schema) {
    Set<String> known = new HashSet<>();
    Set<String> secrets = new HashSet<>();
    for (JsonNode properties : schema.findValues("properties")) {
      Iterator<Map.Entry<String, JsonNode>> fields = properties.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        known.add(field.getKey());
        if (isSecret(field.getValue())) {
          secrets.add(field.getKey());
        }
      }
    }
    return key ->
        secrets.contains(key) || (!known.contains(key) && CredentialRedactor.isSensitiveName(key));
  }

  /**
   * Whether the schema of a property marks it as a password, or as another secret: one that Hop GUI
   * hides, but that Hop doesn't encode.
   */
  private static boolean isSecret(JsonNode property) {
    return property.path(JsonMetadataSchema.PASSWORD).asBoolean()
        || property.path(JsonMetadataSchema.SECRET).asBoolean();
  }

  // ---------------------------------------------------------------------------------------------
  // Propose scope
  // ---------------------------------------------------------------------------------------------

  /** What propose_metadata_object does, for the agent. */
  static final String PROPOSE_DESCRIPTION =
      "Propose a new metadata object of the active Hop project, such as a database connection"
          + " (type rdbms), from JSON as "
          + GET_METADATA_SCHEMA
          + " describes it. The object is checked against the schema, the metadata objects it"
          + " names are looked up, and the server keeps the result as a proposal. Nothing is"
          + " written to the project. Returns the proposal id, the path of the file it will be"
          + " saved to, a diff and what the checks found. A password or another secret only takes"
          + " a variable expression, such as ${DB_PASSWORD}: never put a secret in the object."
          + " The object needs a name that no object of its type in the project has yet.";

  static final String PROPOSE_INPUT =
      """
      {"type": "object",
       "properties": {
         "type": {"type": "string", "description": "The key of the metadata type, such as rdbms"},
         "object": {"type": "object",
           "description": "The object as the JSON schema of its type describes it, with its name"}},
       "required": ["type", "object"]}
      """;

  static Object proposeMetadataObject(Map<String, Object> arguments, IAgentToolContext context)
      throws HopException {
    Object value = arguments.get(OBJECT);
    if (McpProposeTools.holdsPlaceholder(value)) {
      throw new IllegalArgumentException(
          "No proposal was made: the object holds "
              + McpRedactor.REDACTED
              + " or "
              + McpRedactor.REDACTED_CHANGED
              + ", which this server shows in place of a secret. Give a password as a variable"
              + " expression, such as ${DB_PASSWORD}.");
    }
    IHopMetadataProvider metadataProvider = context.getMetadataProvider();
    Class<IHopMetadata> metadataClass =
        metadataClass(metadataProvider, McpTools.text(arguments, TYPE));
    HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
    if (annotation.deprecated()) {
      throw new IllegalArgumentException(
          "Metadata type '"
              + annotation.key()
              + "' is deprecated: Hop no longer creates objects of this type");
    }
    JsonNode json = json(value, OBJECT);
    ObjectNode schema = JsonMetadataSchema.of(metadataClass);
    refuseUnlessValid(annotation.key(), schema, json, metadataProvider);
    IHopMetadata object = parse(metadataClass, json, metadataProvider);
    String name = object.getName();
    refuseBadName(name);

    MetadataFile file = newMetadataFile(context, metadataClass, name, true);
    String content = file.serializer().toJson(object);
    List<String> warnings = new ArrayList<>();
    if (metadataProvider.getSerializer(metadataClass).exists(name)) {
      McpMetadataChanges.refuseMcpConfiguration(metadataClass);
      warnings.add(
          "Another "
              + TranslateUtil.translate(annotation.name(), metadataClass)
              + " named '"
              + name
              + "' is defined outside this project's metadata folder, such as in a parent project:"
              + " the new one takes its place in this project");
    }
    List<AgentToolFinding> findings =
        AgentToolFinding.compare(List.of(), checks(object, metadataClass, context));
    String diff = McpProposeTools.diff(file.path(), true, "", content);
    return context.propose(
        new AgentToolChange(
            McpProposeTools.TYPE_METADATA,
            annotation.key(),
            file.path(),
            true,
            null,
            AgentToolChange.Format.JSON,
            content,
            diff,
            warnings,
            findings));
  }

  /**
   * An argument as JSON: from a JSON object, or from a text that holds one.
   *
   * @param value the argument
   * @param name its name, for the error when it is something else
   */
  static JsonNode json(Object value, String name) {
    JsonNode json;
    if (value instanceof String text) {
      try {
        json = MAPPER.readTree(text);
      } catch (Exception e) {
        throw new IllegalArgumentException(
            "'" + name + "' is not valid JSON: " + e.getMessage(), e);
      }
    } else {
      json = MAPPER.valueToTree(value);
    }
    if (json == null || !json.isObject()) {
      throw new IllegalArgumentException("'" + name + "' is required and must be a JSON object");
    }
    return json;
  }

  /**
   * Refuses an object that doesn't match its schema, has a property its type doesn't have, holds a
   * secret that is not a variable expression, or names a metadata object stored by name that
   * doesn't exist: Hop would drop that property when it reads the object.
   */
  private static void refuseUnlessValid(
      String key, ObjectNode schema, JsonNode json, IHopMetadataProvider metadataProvider)
      throws HopException {
    List<String> problems = new ArrayList<>();
    for (Error error : schemaErrors(schema, json)) {
      problems.add(error.toString());
    }
    if (problems.isEmpty()) {
      problems.addAll(ownProblems(schema, json, metadataProvider));
    }
    refuse(key, problems);
  }

  /** Where JSON doesn't match a schema. */
  static List<Error> schemaErrors(ObjectNode schema, JsonNode json) {
    return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
        .getSchema(schema)
        .validate(json.toString(), InputFormat.JSON);
  }

  /**
   * What is wrong with an object, or a part of one, that its schema leaves open: a property its
   * type doesn't have, a secret that is not a variable expression, or the name of a metadata object
   * that doesn't exist in a property stored by name.
   */
  static List<String> ownProblems(
      ObjectNode schema, JsonNode json, IHopMetadataProvider metadataProvider) throws HopException {
    SchemaWalk walk = new SchemaWalk(schema);
    walk.walk(json, schema, "");
    List<String> problems = new ArrayList<>(walk.problems);
    for (Reference reference : walk.references) {
      problems.addAll(missing(reference, metadataProvider));
    }
    return problems;
  }

  /** Refuses an object of a type when there is a problem with it, and says which. */
  static void refuse(String key, List<String> problems) {
    if (problems.isEmpty()) {
      return;
    }
    List<String> told = new ArrayList<>(problems);
    if (told.size() > MAX_PROBLEMS) {
      told = new ArrayList<>(told.subList(0, MAX_PROBLEMS));
      told.add("...");
    }
    throw new IllegalArgumentException(
        "No proposal was made: the object doesn't fit metadata type '"
            + key
            + "'\n"
            + String.join("\n", told));
  }

  /** A metadata object that a property stores by name, which Hop loads by that name. */
  private record Reference(String path, String key, String name) {}

  private static List<String> missing(Reference reference, IHopMetadataProvider metadataProvider)
      throws HopException {
    Class<IHopMetadata> referenced;
    try {
      referenced = metadataClass(metadataProvider, reference.key());
    } catch (IllegalArgumentException e) {
      return List.of(reference.path() + ": metadata type '" + reference.key() + "' is missing");
    }
    if (metadataProvider.getSerializer(referenced).exists(reference.name())) {
      return List.of();
    }
    return List.of(
        reference.path()
            + ": there is no "
            + reference.key()
            + " object named '"
            + reference.name()
            + "'; this property names an existing object, without variables");
  }

  /**
   * Walks an object along the schema of its type: what the standard keywords leave open, such as a
   * property the type doesn't have, or a secret that is not a variable expression.
   */
  private static final class SchemaWalk {
    private final ObjectNode root;
    private final List<String> problems = new ArrayList<>();
    private final List<Reference> references = new ArrayList<>();

    SchemaWalk(ObjectNode root) {
      this.root = root;
    }

    void walk(JsonNode value, JsonNode schema, String path) {
      if (value == null || value.isNull() || schema == null) {
        return;
      }
      JsonNode resolved = resolve(schema);
      if (resolved.has("anyOf")) {
        JsonNode branch = branch(value, resolved.get("anyOf"));
        if (value.isTextual() && branch != null && isJsonText(branch)) {
          // A list stored as JSON text: what it holds is checked as the list itself
          jsonText(value.asText(), resolved.get("anyOf"), path);
        } else {
          walk(value, branch, path);
        }
        return;
      }
      if (value.isTextual()) {
        text(value.asText(), resolved, path);
      } else if (value.isArray()) {
        for (int i = 0; i < value.size(); i++) {
          walk(value.get(i), resolved.get("items"), path + "/" + i);
        }
      } else if (value.isObject()) {
        object(value, resolved, path);
      }
    }

    private void text(String text, JsonNode schema, String path) {
      if (isSecret(schema) && StringUtils.isNotEmpty(text) && !McpRedactor.isOnlyVariables(text)) {
        problems.add(
            pathOf(path)
                + (schema.has(JsonMetadataSchema.PASSWORD) ? ": a password" : ": a secret")
                + " only takes a variable expression, such as ${DB_PASSWORD}, so that no secret"
                + " passes through this server");
      }
      if (schema.has(JsonMetadataSchema.METADATA_REFERENCE) && StringUtils.isNotEmpty(text)) {
        references.add(
            new Reference(
                pathOf(path), schema.get(JsonMetadataSchema.METADATA_REFERENCE).asText(), text));
      }
    }

    private static boolean isJsonText(JsonNode schema) {
      return "application/json".equals(schema.path("contentMediaType").asText());
    }

    private void jsonText(String text, JsonNode anyOf, String path) {
      JsonNode list;
      try {
        list = MAPPER.readTree(text);
      } catch (Exception e) {
        problems.add(pathOf(path) + ": not a JSON list: " + e.getMessage());
        return;
      }
      for (JsonNode option : anyOf) {
        if (!isJsonText(option) && matchesType(list, resolve(option))) {
          walk(list, option, path);
          return;
        }
      }
      if (!list.isNull()) {
        problems.add(pathOf(path) + ": not a JSON list");
      }
    }

    private void object(JsonNode value, JsonNode schema, String path) {
      if (schema.has("oneOf")) {
        // One property, named by the id of the plugin: {"POSTGRESQL": {...}}
        Iterator<Map.Entry<String, JsonNode>> fields = value.fields();
        while (fields.hasNext()) {
          Map.Entry<String, JsonNode> field = fields.next();
          boolean known = false;
          for (JsonNode option : schema.get("oneOf")) {
            JsonNode property = option.path("properties").get(field.getKey());
            if (property != null) {
              known = true;
              walk(field.getValue(), property, path + "/" + field.getKey());
            }
          }
          if (!known) {
            problems.add(pathOf(path) + ": there is no plugin '" + field.getKey() + "' for it");
          }
        }
        return;
      }
      JsonNode properties = schema.get("properties");
      if (properties == null) {
        // A map, or an object of a type that can't be told: its keys are free
        return;
      }
      Iterator<Map.Entry<String, JsonNode>> fields = value.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        JsonNode property = properties.get(field.getKey());
        if (property == null) {
          problems.add(
              pathOf(path)
                  + ": there is no property '"
                  + field.getKey()
                  + "'; Hop would leave it out");
        } else {
          walk(field.getValue(), property, path + "/" + field.getKey());
        }
      }
    }

    /** The branch of an anyOf that a value of this JSON type takes. */
    private JsonNode branch(JsonNode value, JsonNode anyOf) {
      for (JsonNode option : anyOf) {
        JsonNode resolved = resolve(option);
        if (matchesType(value, resolved)) {
          return option;
        }
      }
      return null;
    }

    private static boolean matchesType(JsonNode value, JsonNode schema) {
      JsonNode type = schema.get("type");
      if (type == null) {
        return value.isObject() && (schema.has("properties") || schema.has("oneOf"));
      }
      String wanted =
          value.isTextual()
              ? "string"
              : value.isArray()
                  ? "array"
                  : value.isObject()
                      ? "object"
                      : value.isBoolean() ? "boolean" : value.isNumber() ? "integer" : "null";
      if (type.isArray()) {
        for (JsonNode element : type) {
          if (wanted.equals(element.asText())) {
            return true;
          }
        }
        return false;
      }
      return wanted.equals(type.asText());
    }

    private JsonNode resolve(JsonNode schema) {
      JsonNode reference = schema.get("$ref");
      if (reference == null) {
        return schema;
      }
      // #/$defs/Name
      String name = StringUtils.substringAfter(reference.asText(), "#/$defs/");
      JsonNode definition = root.path("$defs").get(name);
      return definition == null ? schema : definition;
    }

    private static String pathOf(String path) {
      return path.isEmpty() ? "/" : path;
    }
  }

  /** An object from its JSON, as Hop reads it from a file. */
  static IHopMetadata read(
      Class<IHopMetadata> metadataClass, JsonNode json, IHopMetadataProvider metadataProvider)
      throws HopException, IOException {
    try (JsonParser parser = MAPPER.getFactory().createParser(json.toString())) {
      // Past the opening '{', as the serializer reads a file
      parser.nextToken();
      return new JsonMetadataParser<>(metadataClass, metadataProvider)
          .loadJsonObject(metadataClass, parser);
    }
  }

  private static IHopMetadata parse(
      Class<IHopMetadata> metadataClass, JsonNode json, IHopMetadataProvider metadataProvider) {
    try {
      return read(metadataClass, json, metadataProvider);
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "No proposal was made: Hop can't read the object: "
              + StringUtils.strip(StringUtils.defaultString(e.getMessage())),
          e);
    }
  }

  /** Whether Hop can store an object under a name: one file in the folder of its type. */
  static boolean isFileName(String name) {
    return StringUtils.isNotBlank(name)
        && name.equals(name.trim())
        && !name.startsWith(".")
        && !StringUtils.containsAny(name, '/', '\\')
        && name.chars().noneMatch(Character::isISOControl)
        && !StringUtil.containsVariableToken(name);
  }

  private static void refuseBadName(String name) {
    if (StringUtils.isBlank(name)) {
      throw new IllegalArgumentException("No proposal was made: the object needs a 'name'");
    }
    if (!isFileName(name)) {
      throw new IllegalArgumentException(
          "No proposal was made: '"
              + name
              + "' can't be the name of a metadata object here: no slashes, variables, leading"
              + " dot, or leading or trailing spaces");
    }
  }

  /** What Hop's checks find in an object: the metadata objects it names that don't exist. */
  static List<ICheckResult> checks(
      IHopMetadata object, Class<IHopMetadata> metadataClass, IAgentToolContext context) {
    String kind =
        TranslateUtil.translate(
            metadataClass.getAnnotation(HopMetadata.class).name(), metadataClass);
    List<ICheckResult> remarks =
        new ArrayList<>(
            ReferencedMetadataChecker.checkObject(
                object,
                kind,
                object.getName(),
                null,
                context.getVariables(),
                context.getMetadataProvider()));
    // The checker leaves database connections to the checks of transforms and actions
    for (StringProperty property :
        HopMetadataPropertyWalker.collectStrings(
            object, HopMetadataPropertyType.RDBMS_CONNECTION)) {
      String connection = context.getVariables().resolve(property.value());
      if (StringUtils.isEmpty(connection) || StringUtil.containsVariableToken(connection)) {
        continue;
      }
      try {
        if (!context.getMetadataProvider().getSerializer(DatabaseMeta.class).exists(connection)) {
          remarks.add(
              new CheckResult(
                  ICheckResult.TYPE_RESULT_WARNING,
                  ReferencedMetadataChecker.ERROR_DOES_NOT_EXIST,
                  "Database connection '"
                      + connection
                      + "' assigned on "
                      + kind
                      + " '"
                      + object.getName()
                      + "' does not exist",
                  null));
        }
      } catch (HopException e) {
        // Unable to read the connections: that says nothing about this one
      }
    }
    return remarks;
  }

  // ---------------------------------------------------------------------------------------------
  // Apply scope
  // ---------------------------------------------------------------------------------------------

  /**
   * Save the object of a proposal as Hop GUI saves a new one: in the metadata folder of the active
   * project. Refused when an object of that name exists by now.
   */
  static void apply(AgentToolProposal proposal, IAgentToolContext context) throws HopException {
    IHopMetadataProvider metadataProvider = context.getMetadataProvider();
    Class<IHopMetadata> metadataClass;
    try {
      metadataClass = metadataClass(metadataProvider, proposal.change().metadataType());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          McpApplyTools.notApplied(proposal.id()) + e.getMessage(), e);
    }
    IHopMetadata object =
        parse(metadataClass, json(proposal.change().content(), OBJECT), metadataProvider);
    MetadataFile file;
    try {
      file = newMetadataFile(context, metadataClass, object.getName(), false);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          McpApplyTools.notApplied(proposal.id()) + e.getMessage(), e);
    }
    if (!file.path().equals(proposal.change().path())) {
      throw new IllegalArgumentException(
          McpApplyTools.notApplied(proposal.id())
              + "the metadata folder of the project changed since the proposal was made. Propose"
              + " the object again.");
    }
    file.serializer().save(object);
  }

  /** The file an object of a type is saved to, and the serializer that writes it there. */
  record MetadataFile(String path, JsonMetadataSerializer<IHopMetadata> serializer) {}

  /**
   * The file of a new object: refused when the object exists in the metadata folder of the project,
   * under the type's key or a legacy key.
   */
  private static MetadataFile newMetadataFile(
      IAgentToolContext context, Class<IHopMetadata> metadataClass, String name, boolean proposing)
      throws HopException {
    MetadataFile file = metadataFile(context, metadataClass, name);
    if (file.serializer().findFilename(name) != null) {
      throw new IllegalArgumentException(
          (proposing ? "No proposal was made: " : "")
              + "the project already has a "
              + metadataClass.getAnnotation(HopMetadata.class).key()
              + " object named '"
              + name
              + "'"
              + (proposing
                  ? "; " + McpMetadataChanges.PROPOSE_METADATA_CHANGE + " changes it"
                  : " by now"));
    }
    return file;
  }

  /**
   * The file of an object in the metadata folder of the active project, whether it exists or not:
   * the last metadata folder, where Hop GUI saves an object. Refused when the project keeps its
   * metadata in a way other than a folder, when the folder is outside the project home or when the
   * file is excluded.
   */
  static MetadataFile metadataFile(
      IAgentToolContext context, Class<IHopMetadata> metadataClass, String name)
      throws HopException {
    if (context.getProjectHome() == null) {
      throw new IllegalArgumentException("No project is active");
    }
    List<IHopMetadataProvider> providers =
        HopMetadataUtil.getProviders(context.getMetadataProvider());
    if (providers.isEmpty()) {
      throw new IllegalArgumentException("The active project has no metadata folder");
    }
    IHopMetadataSerializer<IHopMetadata> serializer =
        providers.get(providers.size() - 1).getSerializer(metadataClass);
    if (!(serializer instanceof JsonMetadataSerializer<IHopMetadata> jsonSerializer)) {
      throw new IllegalArgumentException(
          "The active project doesn't keep its metadata in a folder: this server can't reach it");
    }
    String path;
    try {
      FileObject home = HopVfs.getFileObject(context.getProjectHome(), context.getVariables());
      FileObject folder = HopVfs.getFileObject(jsonSerializer.getBaseFolder());
      FileObject file = HopVfs.getFileObject(jsonSerializer.calculateFilename(name));
      if (!folder.getName().equals(file.getParent().getName())) {
        throw new IllegalArgumentException(
            "'" + name + "' can't be the name of a metadata object here");
      }
      if (!home.getName().isDescendent(file.getName())) {
        throw new IllegalArgumentException(
            "The metadata folder of the active project is outside the project home: this server"
                + " only writes in the project home");
      }
      path = home.getName().getRelativeName(file.getName());
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to find the metadata folder of the active project", e);
    }
    if (context.isExcluded(path)) {
      throw new IllegalArgumentException("'" + path + "' is excluded by the MCP configuration");
    }
    return new MetadataFile(path, jsonSerializer);
  }

  private static void putIfNotEmpty(Map<String, Object> map, String key, String value) {
    if (StringUtils.isNotEmpty(value)) {
      map.put(key, value);
    }
  }
}
