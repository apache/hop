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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.Error;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolFinding;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.JsonMetadataSchema;
import org.apache.hop.metadata.serializer.json.JsonMetadataSerializer;

/**
 * Changes to the metadata objects the active project has, such as the host of a database connection
 * or the folder of an execution information location: {@code get_metadata_object} shows the
 * settings of one as it is now, {@code propose_metadata_change} works out a change of some of them
 * and keeps it as a proposal, and applying the proposal saves the object as Hop GUI does.
 *
 * <p>A change is a JSON merge patch (RFC 7396): it names the properties to change, and the others
 * stay as they are. That way a secret stays in the object while the caller never sees it.
 *
 * <p>Only the objects in the metadata folder of the project itself are shown and changed, not those
 * it inherits, such as from a parent project.
 */
final class McpMetadataChanges {
  static final String PROPOSE_METADATA_CHANGE = "propose_metadata_change";

  private static final String TYPE = "type";
  private static final String NAME = "name";
  private static final String CHANGES = "changes";
  private static final int MAX_NAMES = 50;
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /**
   * The properties that say where an object connects to, and so where its secrets go. The name of
   * an Azure storage account does: it is a part of its host.
   */
  private static final Pattern ADDRESS =
      Pattern.compile(
          "(?i).*(?:host|server|url|uri|endpoint|address|nodes|master|storageaccount).*");

  private McpMetadataChanges() {}

  // ---------------------------------------------------------------------------------------------
  // The object as it is now
  // ---------------------------------------------------------------------------------------------

  /**
   * A metadata object of the active project as it is now.
   *
   * @param key the key of its type
   * @param path its file, relative to the project home
   * @param savePath the file it is saved to: another one while it is in the folder of a legacy key
   * @param hash the SHA-256 of its file
   * @param object what Hop reads in the file
   * @param json the object as Hop saves it, without what it doesn't keep of the file
   * @param notKept the paths of what it doesn't keep, such as a property the type doesn't have
   */
  private record Stored(
      Class<IHopMetadata> metadataClass,
      String key,
      JsonMetadataSerializer<IHopMetadata> serializer,
      String path,
      String savePath,
      String hash,
      IHopMetadata object,
      String json,
      List<String> notKept) {}

  /** What get_metadata_object returns: the object as Hop saves it, without its secrets. */
  static Map<String, Object> getMetadataObject(
      Map<String, Object> arguments, IAgentToolContext context, McpRedactor redactor)
      throws HopException {
    Stored stored = stored(arguments, context);
    Predicate<String> secretKeys =
        McpMetadataTools.secretKeys(JsonMetadataSchema.of(stored.metadataClass()));
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(TYPE, stored.key());
    result.put(NAME, stored.object().getName());
    result.put("path", stored.path());
    result.put("object", tree(redactor.redactJson(stored.json(), secretKeys)));
    if (!stored.notKept().isEmpty()) {
      result.put("warnings", List.of(notKeptWarning(stored)));
    }
    return result;
  }

  private static Stored stored(Map<String, Object> arguments, IAgentToolContext context)
      throws HopException {
    return stored(
        McpMetadataTools.metadataClass(
            context.getMetadataProvider(), McpTools.text(arguments, TYPE)),
        McpTools.text(arguments, NAME),
        context);
  }

  /**
   * An object in the metadata folder of the active project, which must have it.
   *
   * @throws IllegalArgumentException when it is not there, or its file may not be read
   */
  private static Stored stored(
      Class<IHopMetadata> metadataClass, String name, IAgentToolContext context)
      throws HopException {
    String key = metadataClass.getAnnotation(HopMetadata.class).key();
    if (!McpMetadataTools.isFileName(name)) {
      throw new IllegalArgumentException(
          "'" + name + "' can't be the name of a metadata object in this project");
    }
    McpMetadataTools.MetadataFile file =
        McpMetadataTools.metadataFile(context, metadataClass, name);
    JsonMetadataSerializer<IHopMetadata> serializer = file.serializer();
    String filename = serializer.findFilename(name);
    if (filename == null) {
      throw new IllegalArgumentException(notThere(metadataClass, key, name, serializer, context));
    }
    String path = path(filename, context);
    if (context.isExcluded(path)) {
      throw new IllegalArgumentException("'" + path + "' is excluded by the MCP configuration");
    }
    byte[] content;
    try (InputStream input = HopVfs.getInputStream(filename)) {
      content = input.readAllBytes();
    } catch (Exception e) {
      throw new HopException("Unable to read '" + path + "'", e);
    }
    JsonNode raw;
    IHopMetadata object;
    String json;
    try {
      raw = MAPPER.readTree(content);
      object = McpMetadataTools.read(metadataClass, raw, context.getMetadataProvider());
      json = serializer.toJson(object);
    } catch (Exception e) {
      throw new IllegalArgumentException("Hop can't read '" + path + "': " + reason(e), e);
    }
    if (!name.equals(object.getName())) {
      throw new IllegalArgumentException(
          "'"
              + path
              + "' holds an object with another name, '"
              + object.getName()
              + "': Hop would save it to another file. Save it under one name in Hop GUI first.");
    }
    List<String> notKept = new ArrayList<>();
    notKept(raw, tree(json), "", notKept);
    return new Stored(
        metadataClass,
        key,
        serializer,
        path,
        file.path(),
        DigestUtils.sha256Hex(content),
        object,
        json,
        notKept);
  }

  /** Says that the project has no such object, which ones it has, and whether it inherits it. */
  private static String notThere(
      Class<IHopMetadata> metadataClass,
      String key,
      String name,
      JsonMetadataSerializer<IHopMetadata> serializer,
      IAgentToolContext context)
      throws HopException {
    if (context.getMetadataProvider().getSerializer(metadataClass).exists(name)) {
      return "The "
          + key
          + " object '"
          + name
          + "' is not defined in this project but outside it, such as in a parent project or the"
          + " shared metadata: this server only shows and changes the objects of the project. "
          + McpMetadataTools.PROPOSE_METADATA_OBJECT
          + " proposes one of that name that takes its place in this project.";
    }
    Collection<String> names = new TreeSet<>();
    for (String object : serializer.listObjectNames()) {
      String filename = serializer.findFilename(object);
      if (filename != null && !context.isExcluded(path(filename, context))) {
        names.add(object);
      }
    }
    String message = "This project has no " + key + " object named '" + name + "'; ";
    if (names.isEmpty()) {
      return message + "it has none of that type";
    }
    return message
        + "it has: "
        + String.join(", ", names.stream().limit(MAX_NAMES).toList())
        + (names.size() > MAX_NAMES ? ", ..." : "");
  }

  private static String path(String filename, IAgentToolContext context) throws HopException {
    try {
      FileObject home = HopVfs.getFileObject(context.getProjectHome(), context.getVariables());
      return home.getName().getRelativeName(HopVfs.getFileObject(filename).getName());
    } catch (Exception e) {
      throw new HopException("Unable to find the metadata folder of the active project", e);
    }
  }

  /** Why a file can't be read, without the text of the file that a JSON error quotes. */
  private static String reason(Exception e) {
    Throwable cause = ExceptionUtils.getRootCause(e);
    if (cause instanceof NullPointerException) {
      // How some of Hop's plugin types fail to load an object of a plugin they don't know
      return "something it uses is missing, such as a plugin that is not installed";
    }
    String message =
        cause instanceof JsonProcessingException json
            ? json.getOriginalMessage()
            : cause.getMessage();
    return StringUtils.defaultIfBlank(StringUtils.strip(message), cause.getClass().getSimpleName());
  }

  /**
   * What is in a file and not in the object as Hop saves it: a property its type doesn't have, and
   * the name of a metadata object that doesn't exist in a property stored by name.
   */
  private static void notKept(JsonNode file, JsonNode saved, String path, List<String> notKept) {
    if (file.isObject() && saved.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> fields = file.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        notKeptValue(
            field.getValue(), saved.get(field.getKey()), path + "/" + field.getKey(), notKept);
      }
    } else if (file.isArray() && saved.isArray()) {
      for (int i = 0; i < file.size(); i++) {
        notKeptValue(file.get(i), saved.get(i), path + "/" + i, notKept);
      }
    }
  }

  private static void notKeptValue(
      JsonNode value, JsonNode saved, String path, List<String> notKept) {
    boolean empty =
        value.isNull()
            || (value.isTextual() && value.asText().isEmpty())
            || (value.isContainerNode() && value.isEmpty());
    if (empty) {
      return;
    }
    if (saved == null || saved.isNull()) {
      notKept.add(path);
    } else {
      notKept(value, saved, path, notKept);
    }
  }

  private static String notKeptWarning(Stored stored) {
    return "Hop leaves out what it can't read in the file as it is now when it saves the object, a"
        + " property the type doesn't have or the name of an object that doesn't exist: "
        + String.join(", ", stored.notKept());
  }

  // ---------------------------------------------------------------------------------------------
  // Propose scope
  // ---------------------------------------------------------------------------------------------

  /** What propose_metadata_change does, for the agent. */
  static final String PROPOSE_DESCRIPTION =
      "Propose a change to a metadata object the active Hop project has, such as the host of a"
          + " database connection (type rdbms), from only the properties to change."
          + " 'changes' is a JSON merge patch on the object as "
          + McpFileTools.GET_METADATA_OBJECT
          + " shows it: an object is merged, a text, a number or a list takes the place of the"
          + " one there, and null puts a property back to what a new object has. The other"
          + " properties stay as they are, secrets included: leave out what shows as [redacted]."
          + " A password or another secret only takes a variable expression, such as"
          + " ${DB_PASSWORD}: never put a secret in 'changes'. To give a property such as"
          + " {\"POSTGRESQL\": {...}} another plugin, also set the plugin it has to null. The object"
          + " keeps its name. The changed object is checked as a new one is, and the server keeps the"
          + " result as a proposal."
          + " Nothing is written to the project. Returns the proposal id, the path of the file, a"
          + " diff, warnings and what the checks found; 'isNew' marks a finding the object doesn't"
          + " have now.";

  static final String PROPOSE_INPUT =
      """
      {"type": "object",
       "properties": {
         "type": {"type": "string", "description": "The key of the metadata type, such as rdbms"},
         "name": {"type": "string", "description": "The name of the object"},
         "changes": {"type": "object",
           "description": "The properties to change, nested as in the object, such as {\\"rdbms\\": {\\"POSTGRESQL\\": {\\"hostname\\": \\"db2\\"}}}"}},
       "required": ["type", "name", "changes"]}
      """;

  static Object proposeMetadataChange(Map<String, Object> arguments, IAgentToolContext context)
      throws HopException {
    Object value = arguments.get(CHANGES);
    if (McpProposeTools.holdsPlaceholder(value)) {
      throw new IllegalArgumentException(
          "No proposal was made: 'changes' holds "
              + McpRedactor.REDACTED
              + " or "
              + McpRedactor.REDACTED_CHANGED
              + ", which this server shows in place of a secret. Leave that property out to keep"
              + " the secret, or give it a variable expression, such as ${DB_PASSWORD}. A list or"
              + " a URL is replaced as a whole: one that has a secret needs a variable expression"
              + " in its place, or is changed in Hop GUI.");
    }
    JsonNode changes = McpMetadataTools.json(value, CHANGES);
    Stored stored = stored(arguments, context);
    refuseMcpConfiguration(stored.metadataClass());
    if (changes.has(NAME) && !stored.object().getName().equals(changes.get(NAME).asText())) {
      throw new IllegalArgumentException(
          "No proposal was made: the object keeps its name, which pipelines, workflows and other"
              + " metadata objects refer to it by. Rename it in Hop GUI.");
    }
    ObjectNode schema = JsonMetadataSchema.of(stored.metadataClass());
    JsonNode now = tree(stored.json());
    JsonNode changed = merge(now, changes);
    McpMetadataTools.refuse(stored.key(), problems(schema, now, changes, changed, context));

    // Encoded passwords compared by what they hold: some encoders write them anew each time
    McpRedactor comparer = new McpRedactor("");
    IHopMetadata object;
    String content;
    String after;
    try {
      object =
          McpMetadataTools.read(stored.metadataClass(), changed, context.getMetadataProvider());
      content = stored.serializer().toJson(object);
      after = comparer.comparableJson(content);
      // An object can change what it is saved as, such as by the id of its plugin
      IHopMetadata saved =
          McpMetadataTools.read(
              stored.metadataClass(), tree(content), context.getMetadataProvider());
      if (!after.equals(comparer.comparableJson(stored.serializer().toJson(saved)))) {
        throw new HopException("it would read something else than it saved");
      }
    } catch (Exception e) {
      throw new IllegalArgumentException(
          "No proposal was made: Hop couldn't read the changed object once it is saved: "
              + reason(e),
          e);
    }
    String before = comparer.comparableJson(stored.json());
    if (before.equals(after)) {
      throw new IllegalArgumentException(
          "No proposal was made: the changes leave the object as it is");
    }
    return context.propose(
        new AgentToolChange(
            McpProposeTools.TYPE_METADATA,
            stored.key(),
            stored.path(),
            false,
            stored.hash(),
            AgentToolChange.Format.JSON,
            content,
            McpProposeTools.diff(stored.path(), false, before, after),
            warnings(stored, schema, tree(before), tree(after)),
            AgentToolFinding.compare(
                McpMetadataTools.checks(stored.object(), stored.metadataClass(), context),
                McpMetadataTools.checks(object, stored.metadataClass(), context))));
  }

  /**
   * Refuses to propose something else for an MCP configuration there is: a caller could give itself
   * more scopes that way, or see the files and secrets that are kept from it.
   */
  static void refuseMcpConfiguration(Class<IHopMetadata> metadataClass) {
    if (McpConfiguration.class.equals(metadataClass)) {
      throw new IllegalArgumentException(
          "No proposal was made: an MCP configuration says what this server may do and show, so it"
              + " is not changed through this server. Change it in Hop GUI.");
    }
  }

  /** A JSON merge patch (RFC 7396): the target with the changes in it, as a copy. */
  static JsonNode merge(JsonNode target, JsonNode changes) {
    if (!changes.isObject()) {
      return changes.deepCopy();
    }
    ObjectNode merged =
        target instanceof ObjectNode object ? object.deepCopy() : MAPPER.createObjectNode();
    Iterator<Map.Entry<String, JsonNode>> fields = changes.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> field = fields.next();
      if (field.getValue().isNull()) {
        merged.remove(field.getKey());
      } else {
        merged.set(field.getKey(), merge(merged.get(field.getKey()), field.getValue()));
      }
    }
    return merged;
  }

  /** What is wrong with a change: with the object it gives, and with what it names itself. */
  private static List<String> problems(
      ObjectNode schema,
      JsonNode now,
      JsonNode changes,
      JsonNode changed,
      IAgentToolContext context)
      throws HopException {
    Collection<String> problems = new LinkedHashSet<>();
    for (Error error : McpMetadataTools.schemaErrors(schema, changed)) {
      String path = error.getInstanceLocation().toString();
      JsonNode before = now.at(path);
      if (before.isObject() && before.size() == 1 && changed.at(path).size() > 1) {
        String plugin = before.fieldNames().next();
        problems.add(
            path
                + ": it has '"
                + plugin
                + "' and takes one plugin: to give it another one, also set '"
                + plugin
                + "' to null");
      } else {
        problems.add(error.toString());
      }
    }
    // Only what the change names: the rest of the object can hold secrets, as it does now
    problems.addAll(McpMetadataTools.ownProblems(schema, changes, context.getMetadataProvider()));
    return List.copyOf(problems);
  }

  private static List<String> warnings(
      Stored stored, ObjectNode schema, JsonNode before, JsonNode after) {
    List<String> warnings = new ArrayList<>();
    if (!stored.path().equals(stored.savePath())) {
      warnings.add(
          "The object is in the folder of a former key of its type: applying saves it to '"
              + stored.savePath()
              + "' and removes '"
              + stored.path()
              + "', as Hop GUI does");
    }
    if (!stored.notKept().isEmpty()) {
      warnings.add(notKeptWarning(stored));
    }
    String redirected = redirected(McpMetadataTools.secretKeys(schema), before, after);
    if (redirected != null) {
      warnings.add(redirected);
    }
    return warnings;
  }

  /**
   * A warning when the change gives an object that keeps a secret another address: whoever answers
   * there gets the secret. The person who reviews the change can't see that from its diff, which
   * only shows the address.
   */
  private static String redirected(Predicate<String> secretKeys, JsonNode before, JsonNode after) {
    Map<Place, Set<String>> textsBefore = new LinkedHashMap<>();
    texts(before, new Place("", ""), textsBefore);
    Map<Place, Set<String>> textsAfter = new LinkedHashMap<>();
    texts(after, new Place("", ""), textsAfter);
    Collection<String> addresses = new TreeSet<>();
    Collection<String> secrets = new TreeSet<>();
    McpRedactor redactor = new McpRedactor("");
    for (Map.Entry<Place, Set<String>> texts : textsAfter.entrySet()) {
      String key = texts.getKey().key();
      for (String text : texts.getValue()) {
        boolean same = textsBefore.getOrDefault(texts.getKey(), Set.of()).contains(text);
        if (secretKeys.test(key)) {
          if (same && !redactor.isEmptyPassword(text)) {
            secrets.add(key);
          }
        } else if (!same && !text.isEmpty() && ADDRESS.matcher(key).matches()) {
          addresses.add(key);
        }
      }
    }
    if (addresses.isEmpty() || secrets.isEmpty()) {
      return null;
    }
    return "The object keeps its secret ("
        + String.join(", ", secrets)
        + ") and gets another address ("
        + String.join(", ", addresses)
        + "): Hop will send the secret there. Make sure the person who agrees to this change knows"
        + " the new address.";
  }

  /**
   * Where a text is in an object: its path, and the key it is under, which for an element of a list
   * is that of the list, wherever it is in it.
   */
  private record Place(String path, String key) {
    Place of(String key) {
      return new Place(path + "/" + key, key);
    }
  }

  /**
   * The texts of an object by their place, those in a text that holds JSON itself included. A value
   * that has its name next to it, such as that of a variable, is under that name.
   */
  private static void texts(JsonNode json, Place place, Map<Place, Set<String>> texts) {
    if (json.isObject()) {
      String name = McpRedactor.valueName(json);
      Iterator<Map.Entry<String, JsonNode>> fields = json.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> field = fields.next();
        boolean named = name != null && McpRedactor.VALUE_KEY.equals(field.getKey());
        texts(field.getValue(), place.of(named ? name : field.getKey()), texts);
      }
    } else if (json.isArray()) {
      for (int i = 0; i < json.size(); i++) {
        JsonNode element = json.get(i);
        boolean anywhere = element.isTextual() || McpRedactor.valueName(element) != null;
        texts(element, anywhere ? place : new Place(place.path() + "/" + i, place.key()), texts);
      }
    } else if (json.isTextual()) {
      texts.computeIfAbsent(place, p -> new LinkedHashSet<>()).add(json.asText());
      if (McpRedactor.holdsJson(json.asText())) {
        try {
          texts(MAPPER.readTree(json.asText()), place, texts);
        } catch (JsonProcessingException e) {
          // Only a text that starts like JSON
        }
      }
    }
  }

  private static JsonNode tree(String json) throws HopException {
    try {
      return MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new HopException("Unable to read the object back: " + e.getOriginalMessage());
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Apply scope
  // ---------------------------------------------------------------------------------------------

  /**
   * Save the changed object of a proposal as Hop GUI saves it. Refused when its file changed since
   * the proposal was made, or when Hop would save something else than the proposal shows.
   */
  static void apply(AgentToolProposal proposal, IAgentToolContext context) throws HopException {
    AgentToolChange change = proposal.change();
    Stored stored;
    IHopMetadata object;
    try {
      Class<IHopMetadata> metadataClass =
          McpMetadataTools.metadataClass(context.getMetadataProvider(), change.metadataType());
      object =
          McpMetadataTools.read(
              metadataClass,
              McpMetadataTools.json(change.content(), "content"),
              context.getMetadataProvider());
      stored = stored(metadataClass, object.getName(), context);
      if (!stored.path().equals(change.path()) || !stored.hash().equals(change.baseHash())) {
        throw new IllegalArgumentException(
            "'"
                + change.path()
                + "' changed since the proposal was made. Propose the change again.");
      }
      McpRedactor comparer = new McpRedactor("");
      if (!comparer
          .comparableJson(stored.serializer().toJson(object))
          .equals(comparer.comparableJson(change.content()))) {
        throw new IllegalArgumentException(
            "Hop would save something else than the proposal shows by now, such as without an"
                + " object it names. Propose the change again.");
      }
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          McpApplyTools.notApplied(proposal.id()) + e.getMessage(), e);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(McpApplyTools.notApplied(proposal.id()) + reason(e), e);
    }
    stored.serializer().save(object);
  }
}
