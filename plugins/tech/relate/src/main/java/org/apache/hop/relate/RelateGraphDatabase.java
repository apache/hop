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

package org.apache.hop.relate;

import ai.relatedb.Database;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.BaseGraphDatabase;
import org.apache.hop.core.graph.GraphDatabaseMeta;
import org.apache.hop.core.graph.GraphDatabasePlugin;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphDialect;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.HopMetadataProperty;

/**
 * Relate, the embedded graph database: the graph lives in this JVM, in memory or in a local file or
 * folder. There is no server to connect to.
 */
@GraphDatabasePlugin(
    id = "RELATE",
    name = "i18n::RelateGraphDatabase.name",
    description = "i18n::RelateGraphDatabase.description",
    documentationUrl = "/metadata-types/graphs/graph-database-connection.html")
@GuiPlugin
@Getter
@Setter
public class RelateGraphDatabase extends BaseGraphDatabase {
  private static final String GROUP = "i18n::RelateGraphDatabase.Group.Store";

  /** The location of a store which lives in memory only. */
  public static final String IN_MEMORY = ":memory:";

  @GuiWidgetElement(
      id = "location",
      order = "0010",
      parentId = GraphDatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.FILENAME,
      typeFilename = RelateStoreTypeFilename.class,
      label = "i18n::RelateGraphDatabase.location.Label",
      toolTip = "i18n::RelateGraphDatabase.location.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String location;

  @GuiWidgetElement(
      id = "readOnly",
      order = "0020",
      parentId = GraphDatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::RelateGraphDatabase.readOnly.Label",
      toolTip = "i18n::RelateGraphDatabase.readOnly.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private boolean readOnly;

  public RelateGraphDatabase() {
    location = IN_MEMORY;
  }

  @Override
  public IGraphDialect getGraphDialect() {
    return RelateGraphDialect.INSTANCE;
  }

  /**
   * Where a store is: in memory, shared by the connections with the same connection name, or in a
   * local file or folder.
   *
   * @param key Identifies the open store in this JVM
   * @param path The location to open, {@link #IN_MEMORY} or an absolute path
   * @param inMemory True for an in-memory store
   * @param readOnly True to open the store without writing to it
   * @param description The store in messages
   */
  record StoreLocation(
      String key, String path, boolean inMemory, boolean readOnly, String description) {}

  /**
   * The store to open. An empty location is an in-memory store. Files are local: the native library
   * of Relate reads and writes them itself, not through Apache Commons VFS.
   */
  StoreLocation getStoreLocation(IVariables variables, String connectionName) throws HopException {
    String realLocation = StringUtils.trimToEmpty(variables.resolve(location));
    if (realLocation.isEmpty() || IN_MEMORY.equalsIgnoreCase(realLocation)) {
      if (readOnly) {
        throw new HopException(
            "An in-memory Relate store can't be read only, in connection " + connectionName);
      }
      return new StoreLocation(
          "memory:" + connectionName, IN_MEMORY, true, false, "in memory (" + connectionName + ")");
    }
    try {
      FileObject fileObject = HopVfs.getFileObject(realLocation, variables);
      if (!"file".equalsIgnoreCase(fileObject.getName().getScheme())) {
        throw new HopException(
            "A Relate store is a local file or folder, not "
                + realLocation
                + ", in connection "
                + connectionName);
      }
      if (!readOnly && fileObject.getParent() != null && !fileObject.getParent().exists()) {
        fileObject.getParent().createFolder();
      }
      String path = HopVfs.getFilename(fileObject);
      return new StoreLocation(
          "file:" + path + (readOnly ? "|read-only" : ""),
          path,
          false,
          readOnly,
          path + (readOnly ? " (read only)" : ""));
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          "Unable to find the location of the Relate store in connection "
              + connectionName
              + ": "
              + realLocation,
          e);
    }
  }

  @Override
  public IGraphConnection connect(ILogChannel log, IVariables variables, String connectionName)
      throws HopException {
    StoreLocation storeLocation = getStoreLocation(variables, connectionName);
    RelateStores.Store store = RelateStores.acquire(storeLocation.key(), () -> open(storeLocation));
    Database.Connection session;
    try {
      session = store.getDatabase().connect();
    } catch (RuntimeException e) {
      RelateStores.release(store);
      throw new HopException(
          "Unable to start a session on Relate store " + storeLocation.description(), e);
    }
    if (storeLocation.inMemory()) {
      RelateStores.holdUntilFinished(store, variables);
    }
    return new RelateGraphConnection(store, session, storeLocation.description(), log);
  }

  private static Database open(StoreLocation storeLocation) throws HopException {
    try {
      return storeLocation.inMemory()
          ? Database.open(IN_MEMORY)
          : openFile(storeLocation.path(), storeLocation.readOnly());
    } catch (RuntimeException | LinkageError e) {
      throw new HopException(
          "Unable to open Relate store "
              + storeLocation.description()
              + ". "
              + getOpenHint(storeLocation)
              + " "
              + e.getMessage(),
          e);
    }
  }

  /** What usually stops a store from opening. */
  static String getOpenHint(StoreLocation storeLocation) {
    if (storeLocation.inMemory()) {
      return "The native Relate library didn't load or start.";
    }
    if (storeLocation.readOnly()) {
      return storeLocation.path().toLowerCase(Locale.ROOT).endsWith(".rl")
          ? "Relate opens folder stores read only, not single .rl files: open this one for writing"
              + " or use a folder store."
          : "A read-only store has to exist already.";
    }
    return "A store is open for writing in one process at a time: if another Hop or Relate process"
        + " has it open, close it there or open it read only.";
  }

  private static Database openFile(String path, boolean readOnly) {
    return readOnly ? Database.openReadOnly(path) : Database.open(path);
  }

  /**
   * Open a session and read the versions of Relate.
   *
   * @return The store and the Relate version
   */
  @Override
  public String test(IVariables variables, String connectionName) throws HopException {
    String version = null;
    try (IGraphConnection connection = connect(null, variables, connectionName)) {
      List<Map<String, Object>> rows = connection.execute("CALL dbms.components()", Map.of());
      for (Map<String, Object> row : rows) {
        if ("Relate".equalsIgnoreCase(String.valueOf(row.get("name")))
            && row.get("versions") instanceof List<?> versions
            && !versions.isEmpty()) {
          version = String.valueOf(versions.get(0));
        }
      }
    }
    String description = getStoreLocation(variables, connectionName).description();
    return version == null ? "Relate " + description : "Relate " + version + ", " + description;
  }
}
