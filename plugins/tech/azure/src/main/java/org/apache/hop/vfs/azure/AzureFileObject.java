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
 *
 */

package org.apache.hop.vfs.azure;

import com.azure.core.http.rest.PagedIterable;
import com.azure.core.util.Context;
import com.azure.storage.blob.BlobClientBuilder;
import com.azure.storage.blob.models.BlobHttpHeaders;
import com.azure.storage.blob.models.BlobProperties;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.models.FileRange;
import com.azure.storage.file.datalake.models.ListFileSystemsOptions;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.options.DataLakeFileInputStreamOptions;
import com.azure.storage.file.datalake.options.DataLakePathDeleteOptions;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.FileType;
import org.apache.commons.vfs2.RandomAccessContent;
import org.apache.commons.vfs2.provider.AbstractFileName;
import org.apache.commons.vfs2.provider.AbstractFileObject;
import org.apache.commons.vfs2.util.RandomAccessMode;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.IRangeReadableFile;
import org.apache.hop.core.vfs.RangeReadRandomAccessContent;

public class AzureFileObject extends AbstractFileObject<AzureFileSystem>
    implements IRangeReadableFile {

  public class BlockBlobOutputStream extends OutputStream {

    private final OutputStream outputStream;
    long written = 0;

    public BlockBlobOutputStream(OutputStream outputStream) {
      this.outputStream = outputStream;
    }

    @Override
    public void write(int b) throws IOException {
      outputStream.write(b);
      written(1);
    }

    @Override
    public void write(byte[] b) throws IOException {
      write(b, 0, b.length);
    }

    protected void written(int len) {
      written += len;
      lastModified = System.currentTimeMillis();
      size = written;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      outputStream.write(b, off, len);
      written(len);
    }

    @Override
    public void close() throws IOException {
      outputStream.close();
    }
  }

  private final DataLakeServiceClient service;
  private boolean attached = false;
  private long size;
  private long lastModified;
  private FileType type;
  private List<String> children = null;
  private DataLakeFileClient dataLakeFileClient;
  private String currentFilePath;
  private PathItem pathItem;
  private PathItem dirPathItem;
  private static final String MARKER_FILE_NAME = ".cvfs.temp";
  private OutputStream blobOutputStream;
  private String containerName;

  public AzureFileObject(
      AbstractFileName fileName, AzureFileSystem fileSystem, DataLakeServiceClient service)
      throws FileSystemException {
    super(fileName, fileSystem);
    this.service = service;
  }

  @Override
  protected void doAttach() throws HopException {
    if (attached) {
      return;
    }
    containerName = ((AzureFileName) getName()).getContainer();
    String fullPath = ((AzureFileName) getName()).getPath();
    ListPathsOptions lpo = new ListPathsOptions();
    children = new ArrayList<>();
    if (isFileSystemRoot(fullPath)) {
      service
          .listFileSystems()
          .iterator()
          .forEachRemaining(
              item -> {
                String containerName = item.getName();
                // Extract just the container name (remove any path after last /)
                String cleanName = StringUtils.substringAfterLast(containerName, "/");
                // If substringAfterLast returns empty, use the full name
                if (StringUtils.isEmpty(cleanName)) {
                  cleanName = containerName;
                }
                // Only add valid, non-empty container names
                if (!StringUtils.isEmpty(cleanName)
                    && !cleanName.equals(".")
                    && !cleanName.equals("..")) {
                  children.add(cleanName);
                }
              });

      size = children.size();
      lastModified = 0;
      type = FileType.FOLDER;
      dataLakeFileClient = null;
      currentFilePath = "";
      return; // Early return for root level - no need to get fileSystemClient
    }

    // Get the fileSystemClient for container and below
    DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);

    if (isContainer(fullPath)) {
      if (containerExists()) {
        type = FileType.FOLDER;
        ListPathsOptions rootLpo = new ListPathsOptions();
        rootLpo.setRecursive(false);
        Map<String, AzureListCache.ChildInfo> cacheEntries = new LinkedHashMap<>();
        fileSystemClient
            .listPaths(rootLpo, null)
            .forEach(
                pi -> {
                  String childName = pi.getName();
                  if (!childName.isEmpty() && !childName.equals(".") && !childName.equals("..")) {
                    children.add(childName);
                    cacheEntries.put(
                        childName,
                        new AzureListCache.ChildInfo(
                            Boolean.TRUE.equals(pi.isDirectory()) ? FileType.FOLDER : FileType.FILE,
                            pi.getContentLength(),
                            pi.getLastModified() != null
                                ? pi.getLastModified().toInstant()
                                : Instant.EPOCH));
                  }
                });
        if (!cacheEntries.isEmpty()) {
          getAbstractFileSystem().putListCache(containerName, "", cacheEntries);
        }
      } else {
        type = FileType.IMAGINARY;
        throw new HopException("Container does not exist: " + fullPath);
      }
    } else {
      String pathAfter = ((AzureFileName) getName()).getPathAfterContainer();
      currentFilePath = pathAfter.startsWith("/") ? pathAfter.substring(1) : pathAfter;
      if (StringUtils.isEmpty(currentFilePath)) {
        type = FileType.FOLDER;
        ListPathsOptions rootLpo = new ListPathsOptions();
        rootLpo.setRecursive(false);
        Map<String, AzureListCache.ChildInfo> cacheEntries = new LinkedHashMap<>();
        fileSystemClient
            .listPaths(rootLpo, null)
            .forEach(
                pi -> {
                  String childName = pi.getName();
                  if (!childName.isEmpty() && !childName.equals(".") && !childName.equals("..")) {
                    children.add(childName);
                    cacheEntries.put(
                        childName,
                        new AzureListCache.ChildInfo(
                            Boolean.TRUE.equals(pi.isDirectory()) ? FileType.FOLDER : FileType.FILE,
                            pi.getContentLength(),
                            pi.getLastModified() != null
                                ? pi.getLastModified().toInstant()
                                : Instant.EPOCH));
                  }
                });
        if (!cacheEntries.isEmpty()) {
          getAbstractFileSystem().putListCache(containerName, "", cacheEntries);
        }
      } else {
        lpo.setPath(currentFilePath);

        String strippedPath = currentFilePath;
        String parentPrefix = AzureListCache.parentPrefix(strippedPath);
        AzureListCache.ChildInfo cached =
            getAbstractFileSystem().getFromListCache(containerName, parentPrefix, strippedPath);

        if (cached != null && cached.type == FileType.FILE) {
          type = FileType.FILE;
          size = cached.size;
          lastModified = cached.lastModified != null ? cached.lastModified.toEpochMilli() : 0;
          dataLakeFileClient = fileSystemClient.getFileClient(currentFilePath);
          attached = true;
          return;
        }

        boolean knownFolder = cached != null && cached.type == FileType.FOLDER;

        if (knownFolder) {
          type = FileType.FOLDER;
          lastModified = cached.lastModified != null ? cached.lastModified.toEpochMilli() : 0;
        }

        if (!knownFolder) {
          DataLakeDirectoryClient directoryClient =
              fileSystemClient.getDirectoryClient(currentFilePath);
          final Boolean exists = directoryClient.exists();

          final Boolean isDirectory =
              exists
                  && fileSystemClient
                      .getDirectoryClient(currentFilePath)
                      .getProperties()
                      .isDirectory();
          final Boolean isFile = !isDirectory;
          if (exists && isFile) {
            dataLakeFileClient = fileSystemClient.getFileClient(currentFilePath);
            size = dataLakeFileClient.getProperties().getFileSize();
            type = FileType.FILE;
            lastModified =
                dataLakeFileClient.getProperties().getLastModified().toEpochSecond() * 1000L;
            return;
          } else if (!exists) {
            lastModified = 0;
            type = FileType.IMAGINARY;
            size = 0;
            pathItem = null;
            dirPathItem = null;
            return;
          }
          type = FileType.FOLDER;
          lastModified = directoryClient.getProperties().getLastModified().toEpochSecond() * 1000L;
        }

        children = new ArrayList<>();
        lpo.setRecursive(false);
        PagedIterable<PathItem> pathItems = fileSystemClient.listPaths(lpo, null);

        final String normalizedCurrentPath;
        String tempPath = currentFilePath;
        if (!tempPath.isEmpty() && !tempPath.endsWith("/")) {
          normalizedCurrentPath = tempPath + "/";
        } else {
          normalizedCurrentPath = tempPath;
        }

        Map<String, AzureListCache.ChildInfo> cacheEntries = new LinkedHashMap<>();
        pathItems.forEach(
            item -> {
              String itemName = item.getName();
              String childName;

              if (!normalizedCurrentPath.isEmpty() && itemName.startsWith(normalizedCurrentPath)) {
                childName = itemName.substring(normalizedCurrentPath.length());
              } else {
                childName = itemName;
              }

              childName = StringUtils.removeStart(childName, "/");

              if (!childName.isEmpty() && !childName.equals(".") && !childName.equals("..")) {
                children.add(childName);
                cacheEntries.put(
                    itemName,
                    new AzureListCache.ChildInfo(
                        Boolean.TRUE.equals(item.isDirectory()) ? FileType.FOLDER : FileType.FILE,
                        item.getContentLength(),
                        item.getLastModified() != null
                            ? item.getLastModified().toInstant()
                            : Instant.EPOCH));
              }
            });
        if (!cacheEntries.isEmpty()) {
          getAbstractFileSystem().putListCache(containerName, normalizedCurrentPath, cacheEntries);
        }
        size = children.size();
      }
    }
  }

  private boolean containerExists() {
    String containerName = ((AzureFileName) getName()).getContainer();
    ListFileSystemsOptions fileSystemsOptions = new ListFileSystemsOptions();
    fileSystemsOptions.setPrefix(containerName);

    final DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);

    try {
      return fileSystemClient.existsWithResponse(Duration.ofSeconds(5), Context.NONE).getValue();
    } catch (IllegalStateException e) {
      return false;
    }
  }

  private boolean isContainer(String fullPath) {
    final String container = ((AzureFileName) getName()).getContainer();
    final String fullPathWithoutTralilingSlash = StringUtils.removeStart(fullPath, "/");
    if (StringUtils.equals(container, fullPathWithoutTralilingSlash)
        && !StringUtils.isEmpty(fullPathWithoutTralilingSlash)) {
      return true;
    }
    return false;
  }

  private static boolean isFileSystemRoot(String fullPath) {
    return "/".equals(fullPath);
  }

  private String getFilePath(String filename) {
    return filename.substring(filename.indexOf('/'));
  }

  @Override
  protected void doDetach() {
    if (this.attached) {
      this.attached = false;
      this.children = null;
      this.size = 0;
      this.type = null;
      this.dataLakeFileClient = null;
      this.currentFilePath = null;
      this.pathItem = null;
      this.dirPathItem = null;
    }
  }

  @Override
  protected void onChange() throws IOException {
    this.refresh();
  }

  @Override
  protected boolean doIsHidden() throws Exception {
    return getName().getBaseName().equals(MARKER_FILE_NAME);
  }

  /**
   * Check if the file can be renamed to the new file This is not a feature supported by Azure SDK,
   * but we can implement renaming by copying the file to the new location and deleting the old one.
   * So renaming a file is possible
   *
   * @param newfile the new file
   * @return
   */
  @Override
  public boolean canRenameTo(FileObject newfile) {
    return true;
  }

  @Override
  protected void doDelete() throws Exception {
    DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);
    DataLakeFileClient fileClient = fileSystemClient.getFileClient(currentFilePath);
    if (fileClient == null) {
      throw new UnsupportedOperationException();
    } else {
      FileObject parent = getParent();
      boolean lastFile = ((AzureFileObject) parent).doListChildren().length == 1;
      try {
        // Create delete options with recursive=true to handle non-empty directories
        DataLakePathDeleteOptions deleteOptions = new DataLakePathDeleteOptions();
        deleteOptions.setIsRecursive(true);

        if (currentFilePath.equals("")) {
          fileClient.deleteIfExistsWithResponse(deleteOptions, null, null);
        } else {
          if (StringUtils.isNotEmpty(currentFilePath) && fileClient.exists()) {
            fileClient.deleteIfExistsWithResponse(deleteOptions, null, null);
          } else if (dirPathItem != null) {
            // For directories, use the directory client with recursive delete
            DataLakeDirectoryClient directoryClient =
                fileSystemClient.getDirectoryClient(currentFilePath);
            if (directoryClient.exists()) {
              directoryClient.deleteIfExistsWithResponse(deleteOptions, null, null);
            }
          } else {
            throw new UnsupportedOperationException();
          }
          // If this was the last file in the create, we create a new
          // marker file to keep the directory open
          if (lastFile) {
            FileObject marker = parent.resolveFile(MARKER_FILE_NAME);
            marker.createFile();
          }
        }
      } finally {
        type = FileType.IMAGINARY;
        children = null;
        size = 0;
        lastModified = 0;
        if (containerName != null && currentFilePath != null) {
          getAbstractFileSystem().invalidateListCacheForParentOf(containerName, currentFilePath);
        }
      }
    }
  }

  @Override
  protected boolean doIsSameFile(FileObject destFile) throws FileSystemException {
    return true;
  }

  @Override
  protected void doRename(FileObject newfile) throws Exception {
    if (!StringUtils.isEmpty(currentFilePath)) {
      DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);
      DataLakeFileClient fileClient = fileSystemClient.getFileClient(currentFilePath);

      // Get the new blob reference
      //      CloudBlobContainer newContainer =
      //          service.getContainerReference(((AzureFileName) newfile.getName()).getContainer());
      //      CloudBlob newBlob =
      //          newContainer.getBlobReferenceFromServer(
      //              ((AzureFileName) newfile.getName()).getPathAfterContainer().substring(1));
      // Start the copy operation
      fileClient.rename(
          containerName, ((AzureFileName) newfile.getName()).getPathAfterContainer().substring(1));
      getAbstractFileSystem().invalidateListCacheForParentOf(containerName, currentFilePath);
      String newPath = ((AzureFileName) newfile.getName()).getPathAfterContainer();
      getAbstractFileSystem()
          .invalidateListCacheForParentOf(containerName, StringUtils.removeStart(newPath, "/"));
    } else {
      throw new FileSystemException("Renaming of directories not supported on this file.");
    }
  }

  @Override
  protected void doCreateFolder() {
    service.getFileSystemClient(containerName).createDirectory(currentFilePath);
    if (containerName != null) {
      getAbstractFileSystem().invalidateListCacheForParentOf(containerName, currentFilePath);
    }
  }

  @Override
  protected long doGetLastModifiedTime() throws Exception {
    return lastModified;
  }

  @Override
  protected OutputStream doGetOutputStream(boolean bAppend) throws Exception {
    if (StringUtils.isEmpty(currentFilePath)) {
      throw new UnsupportedOperationException();
    }
    DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);
    DataLakeFileClient dataLakeFileClient = fileSystemClient.getFileClient(currentFilePath);
    if (dataLakeFileClient != null) {
      if (bAppend) {
        OutputStream appendStream = openAppendStream(dataLakeFileClient);
        if (appendStream != null) {
          return appendStream;
        }
        // Nothing to append to yet, so creating the file below is the correct append semantic.
      }
      type = FileType.FILE;
      getAbstractFileSystem().invalidateListCacheForParentOf(containerName, currentFilePath);
      return new BlockBlobOutputStream(dataLakeFileClient.getOutputStream());
    } else {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * Open a {@link BlockBlobAppendOutputStream} on an existing, non-empty file.
   *
   * <p>Appending has to use the Blob API rather than the Data Lake one: files are written here with
   * {@code DataLakeFileClient.getOutputStream()}, which is a block blob written through the Blob
   * API, and the Data Lake {@code append} operation rejects such files with {@code 409
   * InvalidAppendOperation}.
   *
   * @return the append stream, or null when there is no content to append to and the file should
   *     simply be created
   */
  private OutputStream openAppendStream(DataLakeFileClient fileClient) throws IOException {
    BlockBlobClient blob = blockBlobClientFor(fileClient);
    BlobProperties properties;
    try {
      properties = blob.getProperties();
    } catch (BlobStorageException e) {
      if (e.getStatusCode() == 404) {
        return null;
      }
      throw e;
    }
    if (properties.getBlobSize() <= 0) {
      return null;
    }

    List<String> committedBlockIds = BlockBlobAppendOutputStream.committedBlockIds(blob);
    // Returned to the caller, who closes it. When restaging fails the stream marks itself failed
    // and holds nothing to release: closing it would only skip the commit.
    @SuppressWarnings("java:S2095")
    BlockBlobAppendOutputStream appendStream =
        new BlockBlobAppendOutputStream(
            blob,
            committedBlockIds,
            contentHeadersOf(properties),
            properties.getMetadata(),
            properties.getETag());
    if (committedBlockIds.isEmpty()) {
      // A blob uploaded in a single request has no block list to build on, so its content has to be
      // carried forward or committing our blocks alone would drop it.
      appendStream.restageExistingContent();
    }

    type = FileType.FILE;
    getAbstractFileSystem().invalidateListCacheForParentOf(containerName, currentFilePath);
    return appendStream;
  }

  /**
   * A Blob API client for the same file, reusing the Data Lake client's authenticated pipeline so
   * no credential handling is duplicated. Only the endpoint differs between the two APIs, which is
   * the same swap the Azure SDK makes internally.
   */
  private static BlockBlobClient blockBlobClientFor(DataLakeFileClient fileClient) {
    String blobUrl = fileClient.getFileUrl().replaceFirst("\\.dfs\\.", ".blob.");
    return new BlobClientBuilder()
        .endpoint(blobUrl)
        .pipeline(fileClient.getHttpPipeline())
        .buildClient()
        .getBlockBlobClient();
  }

  /**
   * The content headers the blob already carries. Committing a block list only keeps the headers it
   * is handed, so these have to be replayed or appending would reset the blob's content type.
   */
  private static BlobHttpHeaders contentHeadersOf(BlobProperties properties) {
    return new BlobHttpHeaders()
        .setCacheControl(properties.getCacheControl())
        .setContentDisposition(properties.getContentDisposition())
        .setContentEncoding(properties.getContentEncoding())
        .setContentLanguage(properties.getContentLanguage())
        .setContentType(properties.getContentType());
  }

  @Override
  protected InputStream doGetInputStream() throws Exception {
    if (!currentFilePath.equals("") && type == FileType.FILE) {
      DataLakeFileSystemClient fileSystemClient = service.getFileSystemClient(containerName);
      DataLakeFileClient fileClient = fileSystemClient.getFileClient(currentFilePath);
      if (!fileSystemClient.exists() || !fileClient.exists()) {
        throw new FileSystemException("File not found: " + currentFilePath);
      }
      return new BlobInputStream(
          fileClient.openInputStream(
              new DataLakeFileInputStreamOptions()
                  .setBlockSize(getAbstractFileSystem().getReadBlockSize())),
          size);
    } else {
      throw new UnsupportedOperationException();
    }
  }

  /** The read block size of the connection. */
  @Override
  public int getReadBlockSize() {
    return getAbstractFileSystem().getReadBlockSize();
  }

  /**
   * Reads a byte range with one request: the range has an end, and the SDK's block covers all of
   * it, so nothing past the range is downloaded whatever the connection's read block size.
   */
  @Override
  public InputStream getInputStream(long offset, long length) throws IOException {
    if (currentFilePath.equals("") || type != FileType.FILE) {
      throw new org.apache.commons.vfs2.FileNotFoundException(getName());
    }
    long count = Math.min(length, size - offset);
    if (count <= 0) {
      return InputStream.nullInputStream();
    }
    DataLakeFileClient fileClient =
        service.getFileSystemClient(containerName).getFileClient(currentFilePath);
    return fileClient
        .openInputStream(
            new DataLakeFileInputStreamOptions()
                .setRange(new FileRange(offset, count))
                .setBlockSize((int) Math.min(count, Integer.MAX_VALUE)))
        .getInputStream();
  }

  /**
   * Random access by ranged reads: a seek costs nothing, the next read opens the file at the new
   * position. The SDK downloads its first block (the connection's read block size) when a range is
   * opened.
   */
  @Override
  protected RandomAccessContent doGetRandomAccessContent(RandomAccessMode mode) throws Exception {
    if (currentFilePath.equals("") || type != FileType.FILE) {
      throw new org.apache.commons.vfs2.FileNotFoundException(getName());
    }
    final DataLakeFileClient fileClient =
        service.getFileSystemClient(containerName).getFileClient(currentFilePath);
    return new RangeReadRandomAccessContent(size) {
      @Override
      protected InputStream openStream(long offset) {
        // Not wrapped in BlobInputStream: its size limit counts from the start of the file
        return fileClient
            .openInputStream(
                new DataLakeFileInputStreamOptions()
                    .setRange(new FileRange(offset))
                    .setBlockSize(getAbstractFileSystem().getReadBlockSize()))
            .getInputStream();
      }
    };
  }

  @Override
  protected FileType doGetType() throws Exception {
    return type;
  }

  @Override
  protected String[] doListChildren() throws Exception {
    return children == null
        ? ArrayUtils.toStringArray(getChildren())
        : children.toArray(new String[0]);
  }

  @Override
  public FileObject[] getChildren() throws FileSystemException {
    return super.getChildren();
  }

  @Override
  protected long doGetContentSize() throws Exception {
    return size;
  }

  @Override
  public boolean delete() throws FileSystemException {
    // dataLakeFileClient is only set for some attach paths (e.g. imaginary targets stay null).
    if (dataLakeFileClient == null) {
      return false;
    }
    try {
      if (!dataLakeFileClient.exists()) {
        return false;
      }
      doDelete();
      return true;
    } catch (Exception e) {
      return false;
    }
  }

  private static String removeTrailingSlash(String itemPath) {
    while (itemPath.endsWith("/")) itemPath = itemPath.substring(0, itemPath.length() - 1);
    return itemPath;
  }

  private static String removeLeadingSlash(String relpath) {
    while (relpath.startsWith("/")) relpath = relpath.substring(1);
    return relpath;
  }
}
