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

package org.apache.hop.vfs.gs;

import com.google.api.gax.paging.Page;
import com.google.api.gax.rpc.NotFoundException;
import com.google.cloud.ReadChannel;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.storage.control.v2.DeleteFolderRequest;
import com.google.storage.control.v2.FolderName;
import com.google.storage.control.v2.StorageControlClient;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.commons.vfs2.FileNotFolderException;
import org.apache.commons.vfs2.FileNotFoundException;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.FileType;
import org.apache.commons.vfs2.RandomAccessContent;
import org.apache.commons.vfs2.provider.AbstractFileName;
import org.apache.commons.vfs2.provider.AbstractFileObject;
import org.apache.commons.vfs2.provider.UriParser;
import org.apache.commons.vfs2.util.RandomAccessMode;
import org.apache.hop.core.Const;
import org.apache.hop.core.vfs.IRangeReadableFile;
import org.apache.hop.core.vfs.RangeReadRandomAccessContent;
import org.apache.hop.vfs.gs.config.GoogleCloudConfig;
import org.apache.hop.vfs.gs.config.GoogleCloudConfigSingleton;

public class GoogleStorageFileObject extends AbstractFileObject<GoogleStorageFileSystem>
    implements IRangeReadableFile {

  Blob blob = null;
  Bucket bucket = null;

  String bucketName;
  String bucketPath;
  String scheme;

  private FileType cachedType = null;
  private Long cachedSize = null;
  private Instant cachedLastModified = null;

  protected GoogleStorageFileObject(
      String scheme, AbstractFileName name, GoogleStorageFileSystem fs) {
    super(name, fs);
    this.bucketName = getAbstractFileSystem().getBucketName(getName()).trim();
    this.bucketPath = getAbstractFileSystem().getBucketPath(getName()).trim();
    this.scheme = scheme;
  }

  protected GoogleStorageFileObject(
      String scheme, AbstractFileName name, GoogleStorageFileSystem fs, Bucket bucket, Blob blob) {
    super(name, fs);
    bucketName = getAbstractFileSystem().getBucketName(getName()).trim();
    bucketPath = getAbstractFileSystem().getBucketPath(getName()).trim();
    this.bucket = bucket;
    this.blob = blob;
    this.scheme = scheme;
  }

  private boolean hasBucket() {
    return bucket != null;
  }

  private boolean hasObject() {
    return blob != null;
  }

  /** What attaching found: the bucket, the object and the cached listing information. */
  private record Attached(Bucket bucket, Blob blob, Long size, Instant lastModified) {
    BlobId blobId(String bucketName, String bucketPath) {
      return blob != null ? blob.getBlobId() : BlobId.of(bucketName, bucketPath);
    }
  }

  /**
   * What attaching found, attached again if needed. VFS hands out one file object per name, and
   * closing it detaches it for every user, at any time: also between VFS attaching it and calling a
   * {@code doGet...} method, or between two reads of a field. Read under the lock that attaching
   * and detaching take, a detached object is attached again instead of looking empty or missing.
   */
  private Attached attached() throws FileSystemException {
    synchronized (getAbstractFileSystem()) {
      getType();
      return new Attached(bucket, blob, cachedSize, cachedLastModified);
    }
  }

  @Override
  protected void doAttach() throws Exception {
    try (GoogleStorageObjectContext.Scope ignored = GoogleStorageObjectContext.enter(uri())) {
      attachToStorage();
    }
  }

  private void attachToStorage() throws Exception {
    Storage storage = getAbstractFileSystem().setupStorage();
    if (!bucketName.isEmpty()) {
      if (this.bucket == null) {
        this.bucket = storage.get(bucketName);
      }
      if (!bucketPath.isEmpty() && this.blob == null) {
        String parentPrefix = GoogleStorageListCache.parentPrefix(bucketPath);
        GoogleStorageListCache.ChildInfo cached =
            getAbstractFileSystem().getFromListCache(bucketName, parentPrefix, bucketPath);
        if (cached == null) {
          cached =
              getAbstractFileSystem().getFromListCache(bucketName, parentPrefix, bucketPath + "/");
        }
        if (cached != null) {
          cachedType = cached.type;
          cachedSize = cached.size;
          cachedLastModified = cached.lastModified;
          return;
        }

        this.blob = storage.get(bucketName, bucketPath);
        String parent = getParentFolder(bucketPath);
        String child = lastPathElement(stripTrailingSlash(bucketPath));
        Page<Blob> page =
            storage.list(bucketName, listOptions(parent.isEmpty() ? "" : parent + "/"));
        for (Blob b : page.iterateAll()) {
          if (lastPathElement(stripTrailingSlash(b.getName())).equals(child)) {
            this.blob = b;
            break;
          }
        }
      }
    }
  }

  @Override
  protected long doGetContentSize() throws Exception {
    Attached attached = attached();
    if (attached.size() != null) {
      return attached.size();
    }
    return attached.blob() != null ? attached.blob().getSize() : 0L;
  }

  @Override
  protected InputStream doGetInputStream() throws Exception {
    if (!isFile()) {
      // VFS reports this as "not a file"; a java.io exception would become a generic read error
      throw new FileNotFoundException(getName());
    }
    Storage storage = getAbstractFileSystem().setupStorage();
    ReadChannel channel = storage.reader(attached().blobId(bucketName, bucketPath));
    channel.setChunkSize(getReadBlockSize());
    return new ReadChannelInputStream(channel, reading());
  }

  /** The read block size of the Google Cloud configuration. */
  @Override
  public int getReadBlockSize() {
    return getAbstractFileSystem().getReadBlockSize();
  }

  /**
   * Reads a byte range with one request: the read channel stops at the end of the range, and its
   * chunk covers all of it. Like every ranged read it reads the generation found when the file was
   * attached.
   */
  @Override
  public InputStream getInputStream(long offset, long length) throws IOException {
    if (!isFile()) {
      throw new FileNotFoundException(getName());
    }
    long count;
    try {
      count = Math.min(length, doGetContentSize() - offset);
    } catch (IOException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    }
    if (count <= 0) {
      return InputStream.nullInputStream();
    }
    Storage storage = getAbstractFileSystem().setupStorage();
    ReadChannel channel = storage.reader(attached().blobId(bucketName, bucketPath));
    channel.seek(offset);
    channel.limit(offset + count);
    channel.setChunkSize((int) Math.min(count, Integer.MAX_VALUE));
    return new ReadChannelInputStream(channel, reading());
  }

  /**
   * Random access by seeking a read channel: a seek costs nothing, the next read opens the object
   * at the new position. Every range reads the generation found when the file was attached, so a
   * file replaced meanwhile can't be read half old, half new.
   */
  @Override
  protected RandomAccessContent doGetRandomAccessContent(RandomAccessMode mode) throws Exception {
    if (!isFile()) {
      throw new FileNotFoundException(getName());
    }
    final Storage storage = getAbstractFileSystem().setupStorage();
    final BlobId blobId = attached().blobId(bucketName, bucketPath);
    return new RangeReadRandomAccessContent(doGetContentSize()) {
      @Override
      protected InputStream openStream(long offset) throws IOException {
        ReadChannel channel = storage.reader(blobId);
        channel.setChunkSize(getReadBlockSize());
        channel.seek(offset);
        // Still watched for stalls, like a whole-file read
        return new ReadChannelInputStream(channel, reading());
      }
    };
  }

  /** How this object is named in the retry and stall log. */
  private String uri() {
    return getName().getFriendlyURI();
  }

  private GoogleStorageStallWatchdog.Transfer reading() throws IOException {
    return GoogleStorageStallWatchdog.getInstance()
        .reading(uri(), getAbstractFileSystem().stallLimits());
  }

  private GoogleStorageStallWatchdog.Transfer writing() throws IOException {
    return GoogleStorageStallWatchdog.getInstance()
        .writing(uri(), getAbstractFileSystem().stallLimits());
  }

  @Override
  protected FileType doGetType() throws Exception {
    if (cachedType != null) {
      return cachedType;
    }
    if (getName() instanceof GoogleStorageFileName) {
      return getName().getType();
    }
    if (hasBucket()) {
      if (hasObject()) {
        return blob.isDirectory() ? FileType.FOLDER : FileType.FILE;
      }
      if (bucketPath.isEmpty()) {
        return FileType.FOLDER;
      }
      return FileType.IMAGINARY;
    }
    return FileType.FOLDER;
  }

  @Override
  protected String[] doListChildren() throws Exception {
    if (!isFolder()) {
      throw new FileNotFolderException(getName());
    }
    Storage storage = getAbstractFileSystem().setupStorage();
    List<String> results = new ArrayList<>();
    if (!hasBucket()) {
      Page<Bucket> page = storage.list();
      for (Bucket b : page.iterateAll()) {
        results.add(UriParser.encode(b.getName()));
      }
    } else {
      String prefix;
      if (!bucketPath.isEmpty()) {
        prefix = appendTrailingSlash(bucketPath);
      } else {
        prefix = "";
      }
      Page<Blob> page = storage.list(bucketName, listOptions(prefix));
      Map<String, GoogleStorageListCache.ChildInfo> cacheEntries = new LinkedHashMap<>();
      for (Blob b : page.iterateAll()) {
        if (stripTrailingSlash(b.getName()).equals(stripTrailingSlash(bucketPath))) {
          continue;
        }
        // Child names are parsed as URI paths: escape '%' so it is read literally
        results.add(UriParser.encode(lastPathElement(stripTrailingSlash(b.getName()))));
        FileType childType = b.isDirectory() ? FileType.FOLDER : FileType.FILE;
        long childSize = b.getSize() != null ? b.getSize() : 0L;
        Instant childLastMod =
            b.getUpdateTimeOffsetDateTime() != null
                ? b.getUpdateTimeOffsetDateTime().toInstant()
                : Instant.EPOCH;
        cacheEntries.put(
            b.getName(), new GoogleStorageListCache.ChildInfo(childType, childSize, childLastMod));
      }
      if (!cacheEntries.isEmpty()) {
        getAbstractFileSystem().putListCache(bucketName, prefix, cacheEntries);
      }
    }
    return results.toArray(new String[0]);
  }

  @Override
  protected void doCreateFolder() throws Exception {
    Storage storage = getAbstractFileSystem().setupStorage();
    if (!hasBucket()) {
      this.bucket = storage.create(BucketInfo.newBuilder(bucketName).build());
    } else {
      this.blob =
          storage.create(BlobInfo.newBuilder(bucket, appendTrailingSlash(bucketPath)).build());
      getAbstractFileSystem().invalidateListCacheForParentOf(bucketName, bucketPath);
    }
  }

  @Override
  protected void doDelete() throws Exception {
    if (hasObject()) {
      blob.delete();
      if (isHnsEnabled()) {
        handleHnsDirectoryDeletion(stripLeadingSlash(bucketPath));
      }
    } else if (bucketName != null
        && !bucketName.isEmpty()
        && bucketPath != null
        && !bucketPath.isEmpty()) {
      Storage storage = getAbstractFileSystem().setupStorage();
      String path = stripLeadingSlash(bucketPath);
      Blob found = findBlob(storage, path);
      if (found != null) {
        found.delete();
      }
      if (isHnsEnabled()) {
        handleHnsDirectoryDeletion(path);
      }
    } else {
      throw new IOException("Cannot delete: missing bucket/object path for '" + this + "'");
    }
    getAbstractFileSystem().invalidateListCacheForParentOf(bucketName, bucketPath);
  }

  private Blob findBlob(Storage storage, String path) {
    Blob found = storage.get(BlobId.of(bucketName, path));
    if (found == null) {
      found = storage.get(BlobId.of(bucketName, path + "/"));
    }
    return found;
  }

  private void handleHnsDirectoryDeletion(String path) throws IOException {
    String folderName = FolderName.format("_", bucketName, stripTrailingSlash(path));
    try {
      StorageControlClient controlClient = getAbstractFileSystem().getStorageControlClient();
      DeleteFolderRequest folderRequest =
          DeleteFolderRequest.newBuilder().setName(folderName).build();
      controlClient.deleteFolder(folderRequest);
    } catch (NotFoundException e) {
      // Not an HNS folder, skip.
    }
  }

  /**
   * The options to list one level below a prefix ("" for the bucket root). In a bucket with a
   * hierarchical namespace a folder is a resource of its own: an empty one holds no object, so it
   * is only listed when folders are asked for too.
   */
  private BlobListOption[] listOptions(String prefix) {
    List<BlobListOption> options = new ArrayList<>();
    options.add(BlobListOption.currentDirectory());
    if (!prefix.isEmpty()) {
      options.add(BlobListOption.prefix(prefix));
    }
    if (isHnsEnabled()) {
      options.add(BlobListOption.includeFolders(true));
    }
    return options.toArray(new BlobListOption[0]);
  }

  private boolean isHnsEnabled() {
    if (bucket == null || bucket.getHierarchicalNamespace() == null) {
      return false;
    }
    return bucket.getHierarchicalNamespace().getEnabled();
  }

  @Override
  protected void doDetach() throws Exception {
    bucket = null;
    blob = null;
    cachedType = null;
    cachedSize = null;
    cachedLastModified = null;
  }

  @Override
  protected boolean doSetLastModifiedTime(long modTime) throws Exception {
    // GCS objects are immutable. Returning true keeps modified time identical to created time.
    return true;
  }

  @Override
  protected long doGetLastModifiedTime() throws Exception {
    Attached attached = attached();
    if (attached.lastModified() != null && !Instant.EPOCH.equals(attached.lastModified())) {
      return attached.lastModified().toEpochMilli();
    }
    if (attached.blob() != null) {
      GoogleCloudConfig config = GoogleCloudConfigSingleton.getConfig();
      if (isFolder()) {
        // Only return the last modified time for a folder if the user wants to scan for it.

        if (Boolean.TRUE.equals(config.getScanFoldersForLastModifDate())
            || Const.toBoolean(System.getenv(Const.HOP_GCP_GET_FOLDER_LASTMODIFICATION_DATE))) {
          return getLatestModifiedFileTime().toInstant().toEpochMilli();
        } else {
          return 0;
        }
      }
      return attached.blob().getUpdateTime();
    }
    if (attached.bucket() != null) {
      return attached.bucket().getCreateTime();
    } else {
      return 0L;
    }
  }

  @Override
  protected OutputStream doGetOutputStream(boolean bAppend) throws Exception {
    if (isFolder()) {
      throw new IOException("Object is a directory or bucket");
    }
    if (!hasBucket()) {
      throw new IOException("Object must be placed in bucket");
    }
    if (bucketPath.isEmpty()) {
      throw new IOException("Object needs a path within the bucket");
    }
    Storage storage = getAbstractFileSystem().setupStorage();
    String objectName = stripTrailingSlash(bucketPath);

    if (bAppend) {
      Blob current = storage.get(BlobId.of(bucketName, objectName));
      if (current != null && current.getSize() != null && current.getSize() > 0) {
        return openComposeAppendStream(storage, current, objectName);
      }
    }

    if (!hasObject()) {
      this.blob = storage.create(BlobInfo.newBuilder(bucket, objectName).build());
    }
    getAbstractFileSystem().invalidateListCacheForParentOf(bucketName, bucketPath);
    return new WriteChannelOutputStream(storage.writer(blob), writing());
  }

  /**
   * Open a {@link ComposeAppendOutputStream} that streams the appended bytes into a throwaway
   * temporary object next to the target and, on close, composes {@code target + temp} back onto the
   * target. See <a href="https://cloud.google.com/storage/docs/composite-objects#appends">GCS
   * appends</a>.
   */
  private OutputStream openComposeAppendStream(Storage storage, Blob current, String objectName)
      throws IOException {
    String tempName = objectName + ".hop-append-" + UUID.randomUUID() + ".tmp";
    GoogleStorageStallWatchdog.Transfer transfer = writing();
    WriteChannel tempChannel = storage.writer(BlobInfo.newBuilder(bucketName, tempName).build());
    getAbstractFileSystem().invalidateListCacheForParentOf(bucketName, bucketPath);
    return new ComposeAppendOutputStream(
        storage, bucketName, objectName, tempName, current.getGeneration(), tempChannel, transfer);
  }

  @Override
  protected FileObject[] doListChildrenResolved() throws Exception {
    if (!isFolder()) {
      throw new FileNotFolderException(getName());
    }
    Storage storage = getAbstractFileSystem().setupStorage();
    List<FileObject> results = new ArrayList<>();
    if (!hasBucket()) {
      Page<Bucket> page = storage.list();
      for (Bucket b : page.iterateAll()) {
        results.add(getAbstractFileSystem().resolveFile("/" + UriParser.encode(b.getName())));
      }
    } else {
      String prefix;
      if (!bucketPath.isEmpty()) {
        prefix = appendTrailingSlash(bucketPath);
      } else {
        prefix = "";
      }
      Page<Blob> page = storage.list(bucketName, listOptions(prefix));
      Map<String, GoogleStorageListCache.ChildInfo> cacheEntries = new LinkedHashMap<>();
      for (Blob b : page.iterateAll()) {
        if (stripTrailingSlash(b.getName()).equals(stripTrailingSlash(bucketPath))) {
          continue;
        }
        FileType childType = b.isDirectory() ? FileType.FOLDER : FileType.FILE;
        long childSize = b.getSize() != null ? b.getSize() : 0L;
        Instant childLastMod =
            b.getUpdateTimeOffsetDateTime() != null
                ? b.getUpdateTimeOffsetDateTime().toInstant()
                : Instant.EPOCH;
        cacheEntries.put(
            b.getName(), new GoogleStorageListCache.ChildInfo(childType, childSize, childLastMod));
        results.add(
            getAbstractFileSystem()
                .resolveFile(
                    "/" + bucketName + "/" + UriParser.encode(stripTrailingSlash(b.getName()))));
      }
      if (!cacheEntries.isEmpty()) {
        getAbstractFileSystem().putListCache(bucketName, prefix, cacheEntries);
      }
    }
    return results.toArray(new FileObject[0]);
  }

  String getParentFolder(String name) {
    name = stripTrailingSlash(name);
    int idx = name.lastIndexOf('/');
    if (idx > -1) {
      return name.substring(0, idx);
    }
    return "";
  }

  boolean hasTrailingSlash(String name) {
    return name.endsWith("/");
  }

  String stripTrailingSlash(String name) {
    if (name.endsWith("/")) {
      return name.substring(0, name.length() - 1);
    }
    return name;
  }

  String appendTrailingSlash(String name) {
    if (!name.endsWith("/")) {
      return name + "/";
    }
    return name;
  }

  String stripLeadingSlash(String name) {
    if (name.startsWith("/")) {
      return name.substring(1);
    }
    return name;
  }

  String lastPathElement(String name) {
    int idx = name.lastIndexOf('/');
    if (idx > -1) {
      return name.substring(idx + 1);
    } else {
      return name;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GoogleStorageFileObject that = (GoogleStorageFileObject) o;

    return Objects.equals(getName().getPath(), that.getName().getPath());
  }

  @Override
  public int hashCode() {
    return Objects.hash(getName().getPath());
  }

  private OffsetDateTime getLatestModifiedFileTime() throws IOException {
    Storage storage = getAbstractFileSystem().setupStorage();
    OffsetDateTime latest = OffsetDateTime.ofInstant(Instant.EPOCH, ZoneOffset.UTC);
    Page<Blob> page =
        storage.list(
            bucketName, BlobListOption.prefix(stripLeadingSlash(appendTrailingSlash(bucketPath))));
    for (Blob blob : page.iterateAll()) {
      if (!blob.isDirectory()) {
        OffsetDateTime updated = blob.getUpdateTimeOffsetDateTime();
        if (updated != null && updated.isAfter(latest)) {
          latest = updated;
        }
      }
    }
    return latest;
  }
}
