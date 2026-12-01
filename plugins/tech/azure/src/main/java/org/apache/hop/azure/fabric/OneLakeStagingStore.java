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

package org.apache.hop.azure.fabric;

import java.nio.file.Path;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.fatjar.IStagingStore;

/**
 * A staging folder in the files of a Fabric lakehouse, in OneLake. The Spark of the lakehouse reads
 * the files with their {@code abfss://} URL.
 */
final class OneLakeStagingStore implements IStagingStore {

  static final String ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com";

  private final OneLakeFiles files;
  private final String workspace;
  private final String folder;

  /**
   * @param folder the folder in the workspace: {@code <lakehouse id>/Files/...}
   */
  OneLakeStagingStore(OneLakeFiles files, String workspace, String folder) {
    this.files = files;
    this.workspace = workspace;
    this.folder = folder;
  }

  /**
   * The folder in the workspace for a staging folder of the run configuration: a folder in the
   * lakehouse files ({@code hop/staging} or {@code Files/hop/staging}), or an {@code abfss://} URL
   * of a folder in the lakehouse files.
   */
  static String workspaceFolder(String stagingFolder, String workspace, String lakehouse)
      throws HopException {
    String value = StringUtils.strip(StringUtils.trimToEmpty(stagingFolder), "/");
    String prefix = "abfss://" + workspace + "@" + ONELAKE_HOST + "/";
    if (value.startsWith("abfss://")) {
      if (!value.startsWith(prefix)) {
        throw new HopException(
            "The staging folder '"
                + stagingFolder
                + "' is not in OneLake workspace "
                + workspace
                + ": use a folder of the lakehouse files such as hop/staging.");
      }
      value = value.substring(prefix.length());
      if (!value.startsWith(lakehouse + "/Files")) {
        throw new HopException(
            "The staging folder '"
                + stagingFolder
                + "' is not in the files of lakehouse "
                + lakehouse
                + ": use a folder such as hop/staging.");
      }
      return StringUtils.stripEnd(value, "/");
    }
    if (value.equals("Files") || value.startsWith("Files/")) {
      value = StringUtils.removeStart(StringUtils.removeStart(value, "Files"), "/");
    }
    if (value.isEmpty()) {
      throw new HopException(
          "A Fabric run needs a staging folder in the lakehouse files, such as hop/staging.");
    }
    return lakehouse + "/Files/" + value;
  }

  private String path(String name) {
    return folder + "/" + name;
  }

  @Override
  public long size(String name) throws HopException {
    return files.size(path(name));
  }

  @Override
  public void upload(Path localFile, String name) throws HopException {
    files.upload(localFile, path(name));
  }

  @Override
  public String location(String name) {
    return "abfss://" + workspace + "@" + ONELAKE_HOST + "/" + path(name);
  }

  @Override
  public String clusterUrl(String name) {
    return location(name);
  }

  @Override
  public boolean supportsCleanup() {
    return true;
  }

  @Override
  public List<StagedFile> list() throws HopException {
    return files.list(folder);
  }

  @Override
  public void delete(String name) throws HopException {
    files.delete(path(name));
  }

  @Override
  public void writeText(String name, String text) throws HopException {
    files.writeText(path(name), text);
  }

  @Override
  public String readText(String name) throws HopException {
    return files.readText(path(name));
  }
}
