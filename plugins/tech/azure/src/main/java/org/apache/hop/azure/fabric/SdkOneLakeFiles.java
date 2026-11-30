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

import com.azure.core.credential.TokenCredential;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathItem;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.fatjar.IStagingStore.StagedFile;

/** {@link OneLakeFiles} through the ADLS Gen2 client: OneLake speaks the same API. */
final class SdkOneLakeFiles implements OneLakeFiles {

  static final String ONELAKE_ENDPOINT = "https://onelake.dfs.fabric.microsoft.com";

  private final DataLakeFileSystemClient workspace;

  SdkOneLakeFiles(TokenCredential credential, String workspaceId) {
    this.workspace =
        new DataLakeServiceClientBuilder()
            .endpoint(ONELAKE_ENDPOINT)
            .credential(credential)
            .buildClient()
            .getFileSystemClient(workspaceId);
  }

  @Override
  public long size(String path) throws HopException {
    try {
      return workspace.getFileClient(path).getProperties().getFileSize();
    } catch (DataLakeStorageException e) {
      if (e.getStatusCode() == 404) {
        return -1L;
      }
      throw failed("read", path, e);
    }
  }

  @Override
  public void upload(Path localFile, String path) throws HopException {
    try {
      workspace.getFileClient(path).uploadFromFile(localFile.toString(), true);
    } catch (RuntimeException e) {
      throw failed("upload", path, e);
    }
  }

  @Override
  public List<StagedFile> list(String folder) throws HopException {
    List<StagedFile> files = new ArrayList<>();
    try {
      for (PathItem item :
          workspace.listPaths(new ListPathsOptions().setPath(folder).setRecursive(false), null)) {
        if (!item.isDirectory()) {
          String name = item.getName();
          files.add(
              new StagedFile(
                  name.substring(name.lastIndexOf('/') + 1),
                  item.getContentLength(),
                  item.getLastModified() == null
                      ? 0L
                      : item.getLastModified().toInstant().toEpochMilli()));
        }
      }
    } catch (DataLakeStorageException e) {
      if (e.getStatusCode() == 404) {
        // Nothing staged yet
        return files;
      }
      throw failed("list", folder, e);
    }
    return files;
  }

  @Override
  public void delete(String path) throws HopException {
    try {
      workspace.getFileClient(path).delete();
    } catch (RuntimeException e) {
      throw failed("delete", path, e);
    }
  }

  @Override
  public void writeText(String path, String text) throws HopException {
    byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
    try {
      workspace.getFileClient(path).upload(new ByteArrayInputStream(bytes), bytes.length, true);
    } catch (RuntimeException e) {
      throw failed("write", path, e);
    }
  }

  @Override
  public String readText(String path) throws HopException {
    DataLakeFileClient file = workspace.getFileClient(path);
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try {
      file.read(bytes);
    } catch (DataLakeStorageException e) {
      if (e.getStatusCode() == 404) {
        return null;
      }
      throw failed("read", path, e);
    }
    return bytes.toString(StandardCharsets.UTF_8);
  }

  private HopException failed(String what, String path, RuntimeException e) {
    return new HopException(
        "Unable to "
            + what
            + " "
            + path
            + " in OneLake workspace "
            + workspace.getFileSystemName()
            + ": "
            + e.getMessage(),
        e);
  }
}
