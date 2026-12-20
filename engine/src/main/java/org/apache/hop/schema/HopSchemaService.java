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

package org.apache.hop.schema;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointList;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.metadata.serializer.json.JsonMetadataSchema;
import org.apache.hop.metadata.util.HopMetadataUtil;

/**
 * Describes what Hop stores and where plugins hook in, for the tools and people that write it: a
 * JSON Schema per metadata type and the list of extension points.
 */
public final class HopSchemaService {
  /** The folder of an export that holds the metadata schemas. */
  public static final String METADATA_FOLDER = "metadata";

  /** The file name of a metadata schema is the type key with this extension. */
  public static final String SCHEMA_EXTENSION = ".schema.json";

  /** The file of an export that lists the extension points. */
  public static final String EXTENSION_POINTS_FILE = "extension-points.json";

  private static final ObjectMapper MAPPER =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private HopSchemaService() {}

  /** The keys of the registered metadata types, sorted. */
  public static List<String> metadataKeys() throws HopException {
    return new ArrayList<>(metadataClasses().keySet());
  }

  /**
   * The JSON Schema of a metadata type.
   *
   * @param key the key of the type, or a key it had before it was renamed
   * @throws HopException when no registered type has the key
   */
  public static ObjectNode metadataSchema(String key) throws HopException {
    return JsonMetadataSchema.of(metadataClass(key));
  }

  /**
   * The class of a metadata type.
   *
   * @param key the key of the type, or a key it had before it was renamed
   * @throws HopException when no registered type has the key
   */
  public static Class<? extends IHopMetadata> metadataClass(String key) throws HopException {
    for (Class<? extends IHopMetadata> metadataClass : metadataClasses().values()) {
      if (HopMetadataUtil.getAllKeys(metadataClass.getAnnotation(HopMetadata.class))
          .contains(key)) {
        return metadataClass;
      }
    }
    throw new HopException("There is no metadata type with key '" + key + "'");
  }

  /** The extension points and the plugins that hook into them. */
  public static ArrayNode extensionPoints() {
    ArrayNode list = MAPPER.createArrayNode();
    for (ExtensionPointList.Entry entry : ExtensionPointList.list()) {
      ObjectNode node = list.addObject();
      node.put("id", entry.id());
      if (entry.description() != null) {
        node.put("description", entry.description());
      }
      if (entry.providedClass() != null) {
        node.put("providedClass", entry.providedClass());
      }
      ArrayNode plugins = node.putArray("plugins");
      for (ExtensionPointList.Implementation plugin : entry.plugins()) {
        ObjectNode pluginNode = plugins.addObject();
        pluginNode.put("id", plugin.id());
        pluginNode.put("description", plugin.description());
        pluginNode.put("className", plugin.className());
      }
    }
    return list;
  }

  /**
   * Write the schemas to a folder: {@value #METADATA_FOLDER}/&lt;key&gt;{@value #SCHEMA_EXTENSION}
   * for each metadata type and {@value #EXTENSION_POINTS_FILE}.
   *
   * @param folder the folder to write to, created when it doesn't exist
   * @param metadata write the metadata schemas
   * @param extensionPoints write the extension point list
   * @return the files written
   */
  public static List<FileObject> export(
      FileObject folder, boolean metadata, boolean extensionPoints) throws HopException {
    return export(folder, metadata, extensionPoints, false);
  }

  /**
   * Write the schemas to a folder: {@value #METADATA_FOLDER}/&lt;key&gt;{@value #SCHEMA_EXTENSION}
   * for each metadata type, {@value #EXTENSION_POINTS_FILE}, and the XML Schemas of pipelines,
   * workflows and their plugins in {@value HopXmlSchemas#XML_FOLDER}.
   *
   * @param folder the folder to write to, created when it doesn't exist
   * @param metadata write the metadata schemas
   * @param extensionPoints write the extension point list
   * @param xmlSchemas write the XML Schemas; a plugin whose schema can't be made is logged and left
   *     out
   * @return the files written
   */
  public static List<FileObject> export(
      FileObject folder, boolean metadata, boolean extensionPoints, boolean xmlSchemas)
      throws HopException {
    List<FileObject> written = new ArrayList<>();
    try {
      if (metadata) {
        FileObject metadataFolder = folder.resolveFile(METADATA_FOLDER);
        metadataFolder.createFolder();
        for (Map.Entry<String, Class<? extends IHopMetadata>> entry :
            metadataClasses().entrySet()) {
          FileObject file = metadataFolder.resolveFile(entry.getKey() + SCHEMA_EXTENSION);
          write(file, JsonMetadataSchema.of(entry.getValue()));
          written.add(file);
        }
      }
      if (extensionPoints) {
        folder.createFolder();
        FileObject file = folder.resolveFile(EXTENSION_POINTS_FILE);
        write(file, extensionPoints());
        written.add(file);
      }
      if (xmlSchemas) {
        for (String name : HopXmlSchemas.names()) {
          String xml;
          try {
            xml = HopXmlSchemas.toXml(HopXmlSchemas.byName(name));
          } catch (HopException | RuntimeException e) {
            HopXmlSchemas.logSkipped(name, e);
            continue;
          }
          FileObject file = folder.resolveFile(HopXmlSchemas.path(name));
          file.getParent().createFolder();
          try (OutputStream out = HopVfs.getOutputStream(file, false)) {
            out.write(xml.getBytes(StandardCharsets.UTF_8));
          }
          written.add(file);
        }
      }
    } catch (IOException e) {
      throw new HopException(
          "Unable to write the schemas to " + HopVfs.getFriendlyURI(folder) + ": " + e.getMessage(),
          e);
    }
    return written;
  }

  /** A schema or list as indented JSON text. */
  public static String toJson(JsonNode node) throws HopException {
    try {
      return MAPPER.writeValueAsString(node);
    } catch (JsonProcessingException e) {
      throw new HopException("Unable to write JSON: " + e.getMessage(), e);
    }
  }

  private static void write(FileObject file, JsonNode node) throws HopException, IOException {
    try (OutputStream out = HopVfs.getOutputStream(file, false)) {
      out.write(toJson(node).getBytes(StandardCharsets.UTF_8));
      out.write('\n');
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Class<? extends IHopMetadata>> metadataClasses() throws HopException {
    PluginRegistry registry = PluginRegistry.getInstance();
    Map<String, Class<? extends IHopMetadata>> classes = new TreeMap<>();
    for (IPlugin plugin : registry.getPlugins(MetadataPluginType.class)) {
      String className = plugin.getClassMap().get(plugin.getMainType());
      try {
        classes.put(
            plugin.getIds()[0],
            (Class<? extends IHopMetadata>) registry.getClassLoader(plugin).loadClass(className));
      } catch (ClassNotFoundException e) {
        throw new HopException(
            "Unable to load class " + className + " of metadata type " + plugin.getIds()[0], e);
      }
    }
    return classes;
  }
}
