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

import com.fasterxml.jackson.core.JsonFactory;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.json.simple.JSONObject;

/**
 * @param <T>
 */
public class JsonMetadataSerializer<T extends IHopMetadata> implements IHopMetadataSerializer<T> {

  @Setter @Getter protected IHopMetadataProvider metadataProvider;
  @Setter @Getter protected String baseFolder;
  @Setter @Getter protected Class<T> managedClass;
  @Setter @Getter protected String description;

  /**
   * Folders named after the {@link org.apache.hop.metadata.api.HopMetadata#legacyKeys()} of the
   * managed class. Objects are still read from these folders, but they are always saved in the base
   * folder.
   */
  @Setter @Getter protected List<String> legacyFolders;

  protected JsonMetadataParser<T> parser;
  protected IVariables variables;

  protected boolean baseFolderValidated;
  protected boolean baseFolderExists;

  public JsonMetadataSerializer(
      IHopMetadataProvider metadataProvider,
      String baseFolder,
      Class<T> managedClass,
      IVariables variables,
      String description) {
    this(
        metadataProvider,
        baseFolder,
        Collections.emptyList(),
        managedClass,
        variables,
        description);
  }

  public JsonMetadataSerializer(
      IHopMetadataProvider metadataProvider,
      String baseFolder,
      List<String> legacyFolders,
      Class<T> managedClass,
      IVariables variables,
      String description) {
    this.metadataProvider = metadataProvider;
    this.legacyFolders = legacyFolders == null ? Collections.emptyList() : legacyFolders;
    this.baseFolder = baseFolder;
    this.managedClass = managedClass;
    this.parser = new JsonMetadataParser<>(managedClass, metadataProvider);
    this.variables = variables;
    this.description = description;
  }

  @Override
  @SuppressWarnings("java:S106") // stderr until Hop logging is initialized
  public List<T> loadAll() throws HopException {
    List<T> list = new ArrayList<>();
    List<String> names = listObjectNames();
    Collections.sort(names);
    for (String name : names) {
      try {
        T t = load(name);
        if (t != null) {
          list.add(t);
        }
      } catch (Exception e) {
        // One object we can't load (a missing plugin, corrupt JSON, ...) shouldn't keep all the
        // other objects of this type from being loaded.  Log the problem and skip the object.
        // Loading the object by name still reports the error to whoever really needs it.
        //
        String message =
            "Error loading metadata object '"
                + name
                + "' of type "
                + managedClass.getSimpleName()
                + " from folder '"
                + baseFolder
                + "'.  The object is ignored.";
        if (HopLogStore.isInitialized()) {
          LogChannel.GENERAL.logError(message, e);
        } else {
          // Serializers are also used before any logging is available.
          //
          System.err.println(message + Const.CR + Const.getStackTracker(e));
        }
      }
    }
    return list;
  }

  @Override
  public T load(String name) throws HopException {
    if (name == null) {
      throw new HopException("Error: you need to specify the name of the metadata object to load");
    }
    String filename = findFilename(name);
    if (filename == null) {
      return null;
    }

    try {
      // Load the JSON in a streaming fashion so we can parse the properties one by one...
      //
      try (InputStream fileInputStream = HopVfs.getInputStream(filename)) {
        JsonFactory jsonFactory = new JsonFactory();
        try (com.fasterxml.jackson.core.JsonParser jsonParser =
            jsonFactory.createParser(fileInputStream)) {

          // skip opening '{'
          jsonParser.nextToken();

          T t = parser.loadJsonObject(managedClass, jsonParser);
          inheritVariables(t);
          t.setMetadataProviderName(metadataProvider.getDescription());
          return t;
        }
      }
    } catch (Exception e) {
      throw new HopException(
          "Error loading metadata object '" + name + "' from file '" + filename + "'", e);
    }
  }

  /**
   * If the loaded object implements variables we can inherit from it.
   *
   * @param t
   */
  private void inheritVariables(T t) {
    if (t instanceof IVariables iVariables) {
      iVariables.initializeFrom(variables);
    }
  }

  /**
   * If we want to save something with this serializer, a folder needs to exist for the type. If we
   * just want to read something, this is not required, and it's fine if the folder doesn't exist.
   *
   * @throws HopException In case we can't create a folder
   */
  protected void validateBaseFolder(boolean saveOperation) throws HopException {
    if (baseFolderValidated) {
      return;
    }

    // Check if the folder exists...
    //
    FileObject serializerBaseFolder = HopVfs.getFileObject(baseFolder);
    try {
      if (serializerBaseFolder.exists()) {
        baseFolderValidated = true;
        baseFolderExists = true;
      } else {
        if (saveOperation) {
          serializerBaseFolder.createFolder();
          baseFolderValidated = true;
          baseFolderExists = true;
        } else {
          // This read operation doesn't really require a folder to be created, but we haven't
          // validated
          // the base folder either.
          //
          baseFolderExists = false;
        }
      }
    } catch (Exception e) {
      throw new HopException(
          "Error validating or creating folder  '"
              + baseFolder
              + "'to access JSON serialized objects from metadata class "
              + managedClass.getName(),
          e);
    }
  }

  @Override
  public void save(T t) throws HopException {
    if (StringUtils.isEmpty(t.getName())) {
      throw new HopException("Error: To save a metadata object it needs to have a name");
    }

    // Make sure the base folder exists
    //
    validateBaseFolder(true);

    String filename = calculateFilename(t.getName());
    try {

      String formattedJson = toJson(t);

      try (OutputStream outputStream = HopVfs.getOutputStream(filename, false)) {
        outputStream.write(formattedJson.getBytes(StandardCharsets.UTF_8));
        outputStream.flush();

        // Remember where we saved this...
        //
        t.setMetadataProviderName(getMetadataProvider().getDescription());
      } catch (IOException e) {
        throw new HopException("Error serializing JSON to file '" + filename + "'", e);
      }
    } catch (Exception e) {
      throw new HopException(
          "Unable to save object '" + t.getName() + "' to JSON file '" + filename + "'", e);
    }

    // The object now lives in the base folder: a copy in a legacy folder is outdated.
    //
    removeLegacyCopies(t.getName());
  }

  /**
   * The JSON that {@link #save(IHopMetadata)} writes for an object, pretty-printed.
   *
   * @param t the object
   * @return the content of its file
   * @throws HopException when the object can't be serialized
   */
  public String toJson(T t) throws HopException {
    JSONObject jObject = parser.getJsonObject(t);
    Gson gson = (new GsonBuilder()).setPrettyPrinting().create();
    JsonElement je = JsonParser.parseString(jObject.toJSONString());
    return gson.toJson(je);
  }

  /** Removes the files of an object from the legacy folders, moving it to the base folder. */
  private void removeLegacyCopies(String name) throws HopException {
    for (String legacyFolder : legacyFolders) {
      // On a case-insensitive file system a key which only changed case is the same folder: we
      // would delete the file we just saved.
      if (legacyFolder.equalsIgnoreCase(baseFolder)) {
        continue;
      }
      String legacyFilename = calculateFilename(legacyFolder, name);
      try {
        if (HopVfs.fileExists(legacyFilename)) {
          HopVfs.getFileObject(legacyFilename).delete();
          if (HopLogStore.isInitialized()) {
            LogChannel.GENERAL.logBasic(
                "Metadata object '"
                    + name
                    + "' was moved from legacy folder '"
                    + legacyFolder
                    + "' to folder '"
                    + baseFolder
                    + "'");
          }
        }
      } catch (Exception e) {
        throw new HopException(
            "Error removing the legacy copy of metadata object '"
                + name
                + "' in file '"
                + legacyFilename
                + "'",
            e);
      }
    }
  }

  /**
   * @param name the name of the metadata object
   * @return the file in the base folder where the object is saved
   */
  public String calculateFilename(String name) {
    return calculateFilename(baseFolder, name);
  }

  private static String calculateFilename(String folder, String name) {
    return folder + "/" + name + ".json";
  }

  /**
   * Finds the file which holds an existing object: in the base folder or, failing that, in one of
   * the legacy folders.
   *
   * @param name the name of the metadata object
   * @return the file of the object or null if it doesn't exist
   * @throws HopException in case of a file system error
   */
  public String findFilename(String name) throws HopException {
    validateBaseFolder(false);
    if (baseFolderExists) {
      String filename = calculateFilename(name);
      if (HopVfs.fileExists(filename)) {
        return filename;
      }
    }
    for (String legacyFolder : legacyFolders) {
      String filename = calculateFilename(legacyFolder, name);
      if (HopVfs.fileExists(filename)) {
        return filename;
      }
    }
    return null;
  }

  @Override
  public T delete(String name) throws HopException {
    if (name == null) {
      throw new HopException(
          "Error: you need to specify the name of the metadata object to delete");
    }
    if (!exists(name)) {
      throw new HopException("Error: Object '" + name + "' doesn't exist");
    }
    T t = load(name);

    // The object can have been saved in the base folder while an older copy is still sitting in a
    // legacy folder: remove them all or the old copy would come back. The legacy copies go first
    // and the base folder file last: if a delete fails halfway, the file that is left is the one
    // load() reads, never a stale legacy copy in its place.
    //
    List<String> folders = new ArrayList<>(legacyFolders);
    folders.add(baseFolder);
    for (String folder : folders) {
      String filename = calculateFilename(folder, name);
      if (!HopVfs.fileExists(filename)) {
        continue;
      }
      try (FileObject file = HopVfs.getFileObject(filename)) {
        if (!file.delete()) {
          throw new HopException(
              "Error: Object '" + name + "' could not be deleted, filename : " + filename);
        }
      } catch (FileSystemException e) {
        throw new HopException(
            "Error deleting Object '" + name + "' with filename : " + filename, e);
      }
    }
    return t;
  }

  @Override
  public List<String> listObjectNames() throws HopException {
    // An object in the base folder and a legacy folder is listed once.
    //
    Set<String> names = new LinkedHashSet<>();

    // Read-only access doesn't require a folder.  If there is none, we simply don't have objects
    // of the given type: this is not an error.
    //
    validateBaseFolder(false);
    if (baseFolderExists) {
      addObjectNames(baseFolder, names);
    }
    for (String legacyFolder : legacyFolders) {
      if (HopVfs.fileExists(legacyFolder)) {
        addObjectNames(legacyFolder, names);
      }
    }
    return new ArrayList<>(names);
  }

  private static void addObjectNames(String folderName, Set<String> names) throws HopException {
    try {
      FileObject folder = HopVfs.getFileObject(folderName);
      List<FileObject> jsonFiles = HopVfs.findFiles(folder, "json", false);
      for (FileObject jsonFile : jsonFiles) {
        String baseName = jsonFile.getName().getBaseName();
        names.add(baseName.replaceAll("\\.json$", ""));
      }
    } catch (Exception e) {
      throw new HopException("Error searching for JSON files in folder '" + folderName + "'", e);
    }
  }

  @Override
  public boolean exists(String name) throws HopException {
    return findFilename(name) != null;
  }

  /**
   * Stream-parse the JSON file and extract only the top-level {@code virtualPath} field without
   * constructing the managed metadata type. Used by the metadata perspective tree refresh so large
   * projects do not fully deserialize every object (issue #7791).
   */
  @Override
  public String readVirtualPath(String name) throws HopException {
    if (name == null) {
      throw new HopException("Error: you need to specify the name of the metadata object to load");
    }
    String filename = findFilename(name);
    if (filename == null) {
      throw new HopException("Object '" + name + "' does not exist");
    }

    try (InputStream fileInputStream = HopVfs.getInputStream(filename)) {
      JsonFactory jsonFactory = new JsonFactory();
      try (com.fasterxml.jackson.core.JsonParser jsonParser =
          jsonFactory.createParser(fileInputStream)) {
        if (jsonParser.nextToken() != com.fasterxml.jackson.core.JsonToken.START_OBJECT) {
          throw new HopException("Expected a JSON object in file '" + filename + "'");
        }
        while (jsonParser.nextToken() != com.fasterxml.jackson.core.JsonToken.END_OBJECT
            && jsonParser.currentToken() != null) {
          if (jsonParser.currentToken() != com.fasterxml.jackson.core.JsonToken.FIELD_NAME) {
            continue;
          }
          String fieldName = jsonParser.currentName();
          jsonParser.nextToken(); // move to value
          if ("virtualPath".equals(fieldName)) {
            if (jsonParser.currentToken() == com.fasterxml.jackson.core.JsonToken.VALUE_NULL) {
              return "";
            }
            if (jsonParser.currentToken() == com.fasterxml.jackson.core.JsonToken.VALUE_STRING) {
              return Const.NVL(jsonParser.getText(), "");
            }
            // Unexpected type for virtualPath — treat as empty rather than failing the tree.
            jsonParser.skipChildren();
            return "";
          }
          // Skip nested objects/arrays for other fields; scalars are no-ops for skipChildren.
          jsonParser.skipChildren();
        }
        // Field absent: same as HopMetadataBase default.
        return "";
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          "Error reading virtualPath of metadata object '"
              + name
              + "' from file '"
              + filename
              + "'",
          e);
    }
  }
}
