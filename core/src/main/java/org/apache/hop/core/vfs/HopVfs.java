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

package org.apache.hop.core.vfs;

import java.io.EOFException;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.CacheStrategy;
import org.apache.commons.vfs2.Capability;
import org.apache.commons.vfs2.FileContent;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.RandomAccessContent;
import org.apache.commons.vfs2.Selectors;
import org.apache.commons.vfs2.cache.SoftRefFilesCache;
import org.apache.commons.vfs2.impl.DecoratedFileObject;
import org.apache.commons.vfs2.impl.DefaultFileReplicator;
import org.apache.commons.vfs2.impl.DefaultFileSystemManager;
import org.apache.commons.vfs2.impl.FileContentInfoFilenameFactory;
import org.apache.commons.vfs2.impl.StandardFileSystemManager;
import org.apache.commons.vfs2.provider.FileProvider;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.commons.vfs2.util.RandomAccessMode;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.StorageUnitConverter;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.plugin.IVfs;
import org.apache.hop.core.vfs.plugin.VfsPluginType;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;

public class HopVfs {
  private static final Class<?> PKG = HopVfs.class;
  private static final String CONST_THE_VFS_NAMESPACE_OF = "The VFS namespace of ";
  private static final String CONST_FILE = "file://";
  private static final String CONST_FILE_2 = "file:";

  public static final String TEMP_DIR = System.getProperty("java.io.tmpdir");

  /** The one and only file system manager. */
  private static DefaultFileSystemManager fsm;

  /**
   * The variables used to bootstrap the metadata driven providers (the named VFS connections).
   * They're only needed while those providers are being registered, not to resolve individual
   * files.
   */
  private static IVariables bootstrapVariables;

  /** Set once the metadata driven providers have been registered on {@link #fsm}. */
  private static boolean namedProvidersRegistered;

  /**
   * The metadata the named connections on {@link #fsm} were read from, or null while nothing has
   * registered any yet.
   */
  private static IHopMetadataProvider defaultNamespaceProvider;

  /**
   * Guards against re-entrant registration: reading the VFS connection metadata resolves files
   * through this very class.
   */
  private static boolean registeringNamedProviders;

  /**
   * Set the variables to look up the metadata driven VFS providers (the named VFS connections)
   * with. Call this when a project is loaded: its variables are what point at the metadata holding
   * those connections. The named connections of that project are registered the next time the file
   * system manager is used.
   *
   * @param variables the variables to bootstrap the VFS providers with
   */
  public static synchronized void setBootstrapVariables(IVariables variables) {
    if (variables == bootstrapVariables) {
      return;
    }
    bootstrapVariables = variables;

    // Connections of a previous project are registered on the manager and there's no unregistering
    // them, so start over. Nothing registered yet means we can keep the manager as it is: phase 2
    // simply runs with these variables the next time around.
    //
    if (namedProvidersRegistered && !HopVfsNamespaces.isIsolated()) {
      reset();
    }
  }

  /**
   * Get the file system manager. There is only one: it knows both the fixed schemes (file, zip, s3,
   * ...) and the schemes of the named VFS connections in the metadata.
   *
   * @return the file system manager
   */
  public static synchronized DefaultFileSystemManager getFileSystemManager() {
    if (fsm == null) {
      try {
        // Phase 1 : the standard schemes and the fixed schemes of the VFS plugins.
        //
        DefaultFileSystemManager manager = createFileSystemManager();
        manager.init();

        // Publish before phase 2 : registering the metadata driven providers below reads the
        // metadata, and reading metadata resolves files through this very manager.
        //
        fsm = manager;
      } catch (Exception e) {
        throw new HopRuntimeException("Error initializing file system manager : ", e);
      }
    }

    // Phase 2 : the providers of the named VFS connections in the metadata. Only once a project
    // handed us its variables: they're what points us at the metadata holding those connections,
    // and what the providers resolve their credentials with. Everything resolving files before
    // that (reading the configuration, loading the images of the GUI) wants a local file and is
    // served by phase 1 alone.
    //
    if (bootstrapVariables != null && !namedProvidersRegistered && !registeringNamedProviders) {
      // Set before anything else: registering reads metadata, which resolves files, which lands
      // right back here.
      //
      registeringNamedProviders = true;
      try {
        registerNamedProviders(fsm, bootstrapVariables);
        // Remember whose connections these are. Everything running against this same metadata can
        // use this manager and needs no namespace of its own; everything else does. Note it is the
        // provider the manager was *built from* that matters, not whatever is current later on:
        // in Hop Web "current" is per session, and would stop describing this shared manager.
        defaultNamespaceProvider = HopMetadataInstance.getMetadataProvider();
      } finally {
        registeringNamedProviders = false;
        namedProvidersRegistered = true;
      }
    }

    return fsm;
  }

  /**
   * @param variables the variables to bootstrap the metadata driven providers with, in case nothing
   *     did that yet
   * @return the one and only file system manager
   * @see #getFileSystemManager()
   */
  public static synchronized DefaultFileSystemManager getFileSystemManager(IVariables variables) {
    // An execution running against its own metadata - an export on a Hop Server - has its own
    // namespace, with its own named VFS connections. Everything else uses the process wide
    // manager below, exactly as before. See issue #8106.
    HopVfsNamespace namespace = HopVfsNamespaces.resolve(variables);
    DefaultFileSystemManager namespaceManager = managerOf(namespace);
    if (namespaceManager != null) {
      return namespaceManager;
    }
    bootstrapWith(variables);
    return getFileSystemManager();
  }

  /**
   * The file system manager of this namespace, or null when there is nothing usable to resolve
   * with.
   *
   * <p>A namespace is closed once the last user lets go of it, and a closed {@link
   * DefaultFileSystemManager} has dropped every provider it had - the local one included. Handing
   * it a path afterwards fails as {@code "because it is a relative path, and no base URI was
   * provided"}, even for an absolute local path, because there is no longer a provider to claim it.
   *
   * <p>Whoever inherited the namespace is never told that it closed: the binding is copied when a
   * thread is created and never looked at again, and Hop GUI lets go of the previous project's
   * namespace while background work - the linter - is still running on it. See issue #8295.
   *
   * <p>What to do about it depends on who else is in this JVM. With one tenant, the process wide
   * manager is the right answer and not merely a salvage: the work that outlived the namespace
   * belongs to the project that is open now, which is exactly what that manager holds. With several
   * tenants ({@link HopVfsNamespaces#isIsolated()}) it is the wrong answer - the named connections
   * on it are somebody else's - so the namespace builds its own connections again instead. If even
   * that fails, the closed manager is handed back and the caller gets the error it would have got
   * before: silently resolving one tenant's files through another's is worse than failing.
   *
   * @param namespace the namespace to resolve with, may be null
   * @return its manager, or null when the process wide manager should be used instead
   */
  private static DefaultFileSystemManager managerOf(HopVfsNamespace namespace) {
    if (namespace == null) {
      return null;
    }
    DefaultFileSystemManager manager = namespace.getFileSystemManager();
    if (manager != null && manager.hasProvider("file")) {
      return manager;
    }

    if (HopVfsNamespaces.isIsolated()) {
      try {
        namespace.rebuild();
      } catch (Exception e) {
        // Only the rebuild belongs in this try. Logging is what runs before the log store exists,
        // and a failure to say something must not be read as a failure to rebuild.
        if (HopLogStore.isInitialized()) {
          LogChannel.GENERAL.logError(
              CONST_THE_VFS_NAMESPACE_OF
                  + namespace.getDescription()
                  + " was closed while still in use and could not be built again. Files resolved"
                  + " through it keep failing: the process wide manager holds the named connections"
                  + " of another tenant and is not used in its place.",
              e);
        }
        return manager;
      }
      if (HopLogStore.isInitialized()) {
        LogChannel.GENERAL.logBasic(
            CONST_THE_VFS_NAMESPACE_OF
                + namespace.getDescription()
                + " was closed while still in use. Its named connections were read again.");
      }
      return namespace.getFileSystemManager();
    }

    // Resolving a file is one of the first things Hop does, long before there is anywhere to log
    // to, so never let saying this out loud be the thing that fails.
    if (HopLogStore.isInitialized()) {
      LogChannel.GENERAL.logDebug(
          CONST_THE_VFS_NAMESPACE_OF
              + namespace.getDescription()
              + " is closed. Resolving with the process wide file system manager instead.");
    }
    // A thread that inherited the namespace keeps it for as long as it lives - the linter of Hop
    // GUI does. Let go of it here, or every file it resolves from now on comes through this detour.
    HopVfsNamespaces.unbindThreadIfCurrent(namespace);
    return null;
  }

  /**
   * Remember the variables to bootstrap the metadata driven providers with, for as long as nothing
   * bootstrapped them yet. These are the first variables we get to see, so the named connections
   * are looked up in the metadata they point at, the next time the manager is used. An explicit
   * {@link #setBootstrapVariables(IVariables)} always wins.
   */
  private static synchronized void bootstrapWith(IVariables variables) {
    if (variables != null && bootstrapVariables == null) {
      bootstrapVariables = variables;
    }
  }

  /**
   * Register a provider for every named VFS connection in the metadata. A connection which can't be
   * registered is skipped: a single bad connection should never take the whole file system manager
   * down with it.
   */
  private static void registerNamedProviders(
      DefaultFileSystemManager manager, IVariables variables) {
    registerNamedProviders(manager, variables, null);
  }

  /**
   * Register a provider for every named VFS connection, reading them from {@code metadataProvider}
   * when one is given. A null provider leaves every VFS plugin to find the metadata itself from the
   * variables, which is what the process wide manager does.
   *
   * @param manager the manager to register the providers on
   * @param variables the variables the providers resolve their settings with
   * @param metadataProvider the metadata holding the connections, or null to derive it
   */
  static void registerNamedProviders(
      DefaultFileSystemManager manager,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : registry.getPlugins(VfsPluginType.class)) {
      try {
        IVfs iVfs = registry.loadClass(plugin, IVfs.class);
        Map<String, FileProvider> fileProviderMap = iVfs.getProviders(variables, metadataProvider);
        if (fileProviderMap == null) {
          continue;
        }
        for (Map.Entry<String, FileProvider> entry : fileProviderMap.entrySet()) {
          String scheme = entry.getKey();
          if (manager.hasProvider(scheme)) {
            LogChannel.GENERAL.logError(
                "The VFS connection '"
                    + scheme
                    + "' of plugin "
                    + plugin.getIds()[0]
                    + " is ignored: a provider is already registered for that scheme."
                    + " Two named connections can not share a name: rename one of them,"
                    + " otherwise files resolved through '"
                    + scheme
                    + ":' silently use the other connection.");
            continue;
          }
          manager.addProvider(scheme, entry.getValue());
        }
      } catch (Exception e) {
        LogChannel.GENERAL.logError(
            "Error registering provider for VFS plugin "
                + plugin.getIds()[0]
                + " : "
                + plugin.getName(),
            e);
      }
    }
  }

  /**
   * The metadata whose named VFS connections are registered on the process wide file system
   * manager. Anything running against this same metadata is already served by it.
   *
   * @return the metadata behind the process wide manager, or null if nothing registered yet
   */
  static synchronized IHopMetadataProvider getDefaultNamespaceProvider() {
    return defaultNamespaceProvider;
  }

  /**
   * Make sure to close when done using!
   *
   * @return A new standard file system manager
   * @throws HopException
   */
  @SuppressWarnings("java:S2095") // factory: the caller owns the returned manager and closes it
  static DefaultFileSystemManager createFileSystemManager() throws HopException {
    DefaultFileSystemManager fsm = new DefaultFileSystemManager();
    try {
      fsm.addProvider("ram", new org.apache.commons.vfs2.provider.ram.RamFileProvider());
      fsm.addProvider("file", new HopLocalFileProvider());
      fsm.addProvider("res", new org.apache.commons.vfs2.provider.res.ResourceFileProvider());
      fsm.addProvider("zip", new org.apache.commons.vfs2.provider.zip.ZipFileProvider());
      fsm.addProvider("gz", new org.apache.commons.vfs2.provider.gzip.GzipFileProvider());
      fsm.addProvider("jar", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("http", new org.apache.commons.vfs2.provider.http5.Http5FileProvider());
      fsm.addProvider("https", new org.apache.commons.vfs2.provider.http5s.Http5sFileProvider());
      fsm.addProvider("war", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("par", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("ear", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("sar", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("ejb3", new org.apache.commons.vfs2.provider.jar.JarFileProvider());
      fsm.addProvider("tmp", new org.apache.commons.vfs2.provider.temp.TemporaryFileProvider());
      fsm.addProvider("tar", new org.apache.commons.vfs2.provider.tar.TarFileProvider());
      fsm.addProvider("tbz2", new org.apache.commons.vfs2.provider.tar.TarFileProvider());
      fsm.addProvider("tgz", new org.apache.commons.vfs2.provider.tar.TarFileProvider());
      fsm.addProvider("bz2", new org.apache.commons.vfs2.provider.bzip2.Bzip2FileProvider());
      fsm.addProvider(
          "files-cache", new org.apache.commons.vfs2.provider.temp.TemporaryFileProvider());
      fsm.addExtensionMap("jar", "jar");
      fsm.addExtensionMap("zip", "zip");
      fsm.addExtensionMap("gz", "gz");
      fsm.addExtensionMap("tar", "tar");
      fsm.addExtensionMap("tbz2", "tar");
      fsm.addExtensionMap("tgz", "tar");
      fsm.addExtensionMap("bz2", "bz2");
      fsm.addMimeTypeMap("application/x-tar", "tar");
      fsm.addMimeTypeMap("application/x-gzip", "gz");
      fsm.addMimeTypeMap("application/zip", "zip");
      fsm.setFileContentInfoFactory(new FileContentInfoFilenameFactory());

      DefaultFileReplicator replicator = new DefaultFileReplicator();
      fsm.setReplicator(replicator);
      fsm.setTemporaryFileStore(replicator);

      fsm.setFilesCache(new SoftRefFilesCache());
      fsm.setCacheStrategy(CacheStrategy.ON_RESOLVE);

      // Here are extra VFS plugins to register
      //
      PluginRegistry registry = PluginRegistry.getInstance();
      List<IPlugin> plugins = registry.getPlugins(VfsPluginType.class);
      for (IPlugin plugin : plugins) {
        IVfs iVfs = registry.loadClass(plugin, IVfs.class);
        try {
          String[] urlSchemes = iVfs.getUrlSchemes();
          FileProvider provider = iVfs.getProvider();

          // Skip plugins with no fixed scheme (Minio, Databricks): a provider the manager has no
          // scheme for is never reached, and never closed. Phase 2 registers those by name.
          if (urlSchemes == null || urlSchemes.length == 0 || provider == null) {
            continue;
          }
          fsm.addProvider(urlSchemes, provider);
        } catch (Exception e) {
          throw new HopException(
              "Error registering provider for VFS plugin "
                  + plugin.getIds()[0]
                  + " : "
                  + plugin.getName()
                  + " : ",
              e);
        }
      }
      return fsm;
    } catch (Exception e) {
      // Adding a provider starts it, so the ones added so far are closed with the manager.
      fsm.close();
      throw new HopException("Error creating file system manager", e);
    }
  }

  /**
   * Resolve a file in the VFS namespace these variables belong to.
   *
   * <p>Prefer this over {@link #getFileObject(String)} anywhere inside an execution: the variables
   * are what tell us which named VFS connections apply. An execution carrying its own metadata - an
   * export running on a Hop Server - has its own connections, and resolving without variables can
   * only fall back to the namespace bound to the current thread.
   *
   * @param vfsFilename the name of the file to resolve
   * @param variables the variables of the caller
   * @return the file object
   * @see #getFileObject(String)
   */
  public static FileObject getFileObject(String vfsFilename, IVariables variables)
      throws HopFileException {
    return resolveWith(vfsFilename, getFileSystemManager(variables), variables);
  }

  public static synchronized FileObject getFileObject(String vfsFilename) throws HopFileException {
    // Nothing to go on but the thread: the namespace of the execution running on it, if any.
    DefaultFileSystemManager namespaceManager = managerOf(HopVfsNamespaces.getCurrent());
    return resolveWith(
        vfsFilename, namespaceManager == null ? getFileSystemManager() : namespaceManager, null);
  }

  /**
   * Resolves paths that start with {@code ~} (tilde) to the user's home directory.
   *
   * <p>The tilde character is recognized only at the start of a path (e.g. {@code ~}, {@code
   * ~/path}, {@code ~\path} on Windows, or prefixed with {@code file://~} or {@code file:~}). A
   * tilde elsewhere in a path (e.g. {@code /tmp/~} or {@code foo~bar}) or a tilde followed by
   * non-separator characters (e.g. {@code ~username} or {@code ~temp}) is not replaced.
   *
   * @param path the path to resolve
   * @param variables optional variables to look up {@code user.home} from; if null or unset, falls
   *     back to {@code System.getProperty("user.home")}
   * @return the path with leading tilde expanded, or the original path if no tilde prefix applies
   */
  public static String resolveHomeDirectory(String path, IVariables variables) {
    if (path == null || path.isEmpty()) {
      return path;
    }
    String prefix = "";
    String remaining = path;
    if (remaining.startsWith(CONST_FILE)) {
      prefix = CONST_FILE;
      remaining = remaining.substring(CONST_FILE.length());
    } else if (remaining.startsWith(CONST_FILE_2)) {
      prefix = CONST_FILE_2;
      remaining = remaining.substring(CONST_FILE_2.length());
    }

    if (remaining.equals("~") || remaining.startsWith("~/") || remaining.startsWith("~\\")) {
      String userHome = null;
      if (variables != null) {
        userHome = variables.getVariable("user.home");
      }
      if (StringUtils.isEmpty(userHome)) {
        userHome = System.getProperty("user.home");
      }
      if (userHome != null) {
        // Strip trailing slash/backslash from userHome so appending remainder does not duplicate it
        while (userHome.length() > 1 && (userHome.endsWith("/") || userHome.endsWith("\\"))) {
          userHome = userHome.substring(0, userHome.length() - 1);
        }
        if (remaining.equals("~")) {
          remaining = userHome;
        } else {
          remaining = userHome + remaining.substring(1);
        }
        if (!prefix.isEmpty()) {
          if (prefix.equals(CONST_FILE) && !remaining.startsWith("/")) {
            return prefix + "/" + remaining;
          }
          return prefix + remaining;
        }
        return remaining;
      }
    }
    return path;
  }

  /**
   * Resolves paths that start with {@code ~} (tilde) to the user's home directory using {@code
   * System.getProperty("user.home")}.
   *
   * @param path the path to resolve
   * @return the path with leading tilde expanded, or the original path if no tilde prefix applies
   * @see #resolveHomeDirectory(String, IVariables)
   */
  public static String resolveHomeDirectory(String path) {
    return resolveHomeDirectory(path, null);
  }

  private static FileObject resolveWith(
      String vfsFilename, DefaultFileSystemManager fsManager, IVariables variables)
      throws HopFileException {

    try {
      vfsFilename = resolveHomeDirectory(vfsFilename, variables);

      // We have one problem with VFS: if the file is in a subdirectory of the current one:
      // somedir/somefile
      // In that case, VFS doesn't parse the file correctly.
      // We need to put file: in front of it to make it work.
      // However, how are we going to verify this?
      //
      // We are going to see if the filename starts with one of the known protocols like file:
      // zip: ram: smb: jar: etc.
      // If not, we are going to assume it's a file.
      //
      boolean relativeFilename = true;
      String[] initialSchemes = fsManager.getSchemes();

      relativeFilename = checkForScheme(initialSchemes, relativeFilename, vfsFilename);

      String filename;
      if (vfsFilename.startsWith("\\\\")) {
        File file = new File(vfsFilename);
        filename = file.toURI().toString();
      } else {
        if (relativeFilename) {
          File file = new File(vfsFilename);
          filename = file.getAbsolutePath();
        } else {
          filename = vfsFilename;
        }
      }

      return fsManager.resolveFile(filename);
    } catch (Exception e) {
      throw new HopFileException(
          "Unable to get VFS File object for filename '"
              + cleanseFilename(vfsFilename)
              + "' : "
              + e.getMessage(),
          e);
    }
  }

  protected static boolean checkForScheme(
      String[] initialSchemes, boolean relativeFilename, String vfsFilename) {
    if (vfsFilename == null) {
      return false;
    }
    for (int i = 0; i < initialSchemes.length && relativeFilename; i++) {
      if (vfsFilename.startsWith(initialSchemes[i] + ":")) {
        relativeFilename = false;
      }
    }
    return relativeFilename;
  }

  /**
   * Private method for stripping password from filename when a FileObject can not be obtained.
   * getFriendlyURI(FileObject) or getFriendlyURI(String) are the public methods.
   */
  private static String cleanseFilename(String vfsFilename) {
    return vfsFilename.replaceAll(":[^:@/]+@", ":<password>@");
  }

  /**
   * Read a text file (like an XML document). WARNING DO NOT USE FOR DATA FILES.
   *
   * @param vfsFilename the filename or URL to read from
   * @param charset the character set of the string (UTF-8, ISO8859-1, etc.)
   * @return The content of the file as a String
   * @throws org.apache.hop.core.exception.HopFileException ex
   */
  public static String getTextFileContent(String vfsFilename, Charset charset)
      throws HopFileException {
    try {
      InputStream inputStream = getInputStream(vfsFilename);
      InputStreamReader reader = new InputStreamReader(inputStream, charset);
      int c;
      StringBuilder aBuffer = new StringBuilder();
      while ((c = reader.read()) != -1) {
        aBuffer.append((char) c);
      }
      reader.close();
      inputStream.close();

      return aBuffer.toString();
    } catch (IOException e) {
      throw new HopFileException(e);
    }
  }

  public static boolean fileExists(String vfsFilename) throws HopFileException {
    FileObject fileObject = null;
    try {
      fileObject = getFileObject(vfsFilename);
      return fileObject.exists();
    } catch (IOException e) {
      throw new HopFileException(e);
    } finally {
      if (fileObject != null) {
        try {
          fileObject.close();
        } catch (Exception e) {
          /* Ignore */
        }
      }
    }
  }

  /**
   * @see #fileExists(String)
   */
  public static boolean fileExists(String vfsFilename, IVariables variables)
      throws HopFileException {
    bootstrapWith(variables);
    return fileExists(vfsFilename);
  }

  public static boolean isLocalFileSystem(String path) {
    try {
      FileObject fileObject = getFileObject(path);
      return fileObject instanceof LocalFile;
    } catch (HopFileException e) {
      return false;
    }
  }

  public static InputStream getInputStream(FileObject fileObject) throws FileSystemException {
    FileContent content = fileObject.getContent();
    return content.getInputStream();
  }

  /**
   * Whether reading the file can start at a byte offset without fetching the bytes before it. True
   * when its provider implements random access, not just declares it.
   *
   * @param fileObject the file to read
   * @return true if {@link #getInputStream(FileObject, long)} starts reading at the offset directly
   */
  public static boolean supportsRangeRead(FileObject fileObject) {
    if (!fileObject.getFileSystem().hasCapability(Capability.RANDOM_ACCESS_READ)) {
      return false;
    }
    // Some providers declare the capability without implementing it. Opening costs nothing here:
    // nothing is read until the first read.
    try (RandomAccessContent ignored =
        fileObject.getContent().getRandomAccessContent(RandomAccessMode.READ)) {
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  /**
   * Opens a file for reading from a byte offset. Where {@link #supportsRangeRead(FileObject)}
   * holds, reading starts at the offset and closing the stream early stops the transfer; otherwise
   * the bytes before the offset are read and thrown away. An offset at or past the end gives an
   * empty stream. Closing the stream releases everything it opened.
   *
   * @param fileObject the file to read
   * @param offset the first byte to read
   * @return a stream positioned at the offset
   * @throws IOException if the file can't be opened
   */
  public static InputStream getInputStream(FileObject fileObject, long offset) throws IOException {
    if (offset < 0) {
      throw new IOException("Can't read from a negative offset: " + offset);
    }
    // Also at offset 0: a ranged stream closed early stops reading (on S3 a plain stream would
    // download the rest of the object first)
    if (fileObject.getFileSystem().hasCapability(Capability.RANDOM_ACCESS_READ)) {
      RandomAccessContent content = null;
      try {
        content = fileObject.getContent().getRandomAccessContent(RandomAccessMode.READ);
      } catch (FileSystemException e) {
        // Declared but not implemented: read from the start below
      }
      if (content != null) {
        try {
          content.seek(offset);
          return new RandomAccessInputStream(content);
        } catch (IOException e) {
          content.close();
          throw e;
        }
      }
    }
    InputStream in = getInputStream(fileObject);
    try {
      in.skipNBytes(offset);
    } catch (EOFException e) {
      // The offset is past the end: the stream is at the end, so reading gives nothing
    } catch (IOException e) {
      in.close();
      throw e;
    }
    return in;
  }

  /** The read block size of storage that doesn't say what it reads best. */
  public static final int DEFAULT_READ_BLOCK_SIZE = 8 * 1024 * 1024;

  /**
   * Parses a read block size setting of a storage connection: a size like {@code 8MB} or {@code
   * 512KB}, or a number of bytes. Blank means {@link #DEFAULT_READ_BLOCK_SIZE}.
   *
   * @param value the setting, variables resolved
   * @return the read block size in bytes, from 64KB to 256MB
   * @throws IllegalArgumentException if the setting isn't a size in that range
   */
  public static int parseReadBlockSize(String value) {
    if (value == null || value.isBlank()) {
      return DEFAULT_READ_BLOCK_SIZE;
    }
    String text = value.trim();
    long bytes =
        text.chars().allMatch(Character::isDigit)
            ? Long.parseLong(text)
            : new StorageUnitConverter().displaySizeToByteCount(text);
    if (bytes < 64 * 1024 || bytes > 256L * 1024 * 1024) {
      throw new IllegalArgumentException(
          "Invalid read block size '" + value + "': use a size from 64KB to 256MB, like 8MB");
    }
    return (int) bytes;
  }

  /** The provider's file object behind decorations such as a refreshing wrapper. */
  private static FileObject undecorated(FileObject fileObject) {
    FileObject file = fileObject;
    while (file instanceof DecoratedFileObject decorated) {
      file = decorated.getDecoratedFileObject();
    }
    return file;
  }

  /**
   * The bytes per request the storage of a file reads best: the read block size of its connection
   * where the provider has one (see {@link IRangeReadableFile}), otherwise {@link
   * #DEFAULT_READ_BLOCK_SIZE}.
   *
   * @param fileObject the file
   * @return the read block size
   */
  public static int getReadBlockSize(FileObject fileObject) {
    int size = getStorageReadBlockSize(fileObject);
    return size > 0 ? size : DEFAULT_READ_BLOCK_SIZE;
  }

  /**
   * The read block size the storage of a file reports itself (see {@link IRangeReadableFile}), or 0
   * when it doesn't report one, as local files don't.
   *
   * @param fileObject the file
   * @return the storage's read block size, or 0
   */
  public static int getStorageReadBlockSize(FileObject fileObject) {
    if (undecorated(fileObject) instanceof IRangeReadableFile rangeReadable) {
      return Math.max(0, rangeReadable.getReadBlockSize());
    }
    return 0;
  }

  /**
   * Opens a byte range of a file. Where the provider supports it (see {@link IRangeReadableFile})
   * the range is read with one request for exactly its bytes; otherwise this is {@link
   * #getInputStream(FileObject, long)}, and the caller stops reading after {@code length} bytes.
   *
   * @param fileObject the file to read
   * @param offset the first byte to read
   * @param length the number of bytes the caller reads
   * @return a stream positioned at the offset
   * @throws IOException if the file can't be opened
   */
  public static InputStream getInputStream(FileObject fileObject, long offset, long length)
      throws IOException {
    if (offset < 0 || length < 0) {
      throw new IOException("Can't read a negative offset or length: " + offset + ", " + length);
    }
    if (undecorated(fileObject) instanceof IRangeReadableFile rangeReadable) {
      return rangeReadable.getInputStream(offset, length);
    }
    return getInputStream(fileObject, offset);
  }

  /**
   * Opens a file for reading from a byte offset, fetching blocks ahead with several ranged requests
   * at a time (see {@link ReadAheadInputStream}), in blocks of the storage's read block size (see
   * {@link #getReadBlockSize(FileObject)}). On local files, on storage that can't start reading at
   * an offset, or with {@code blocks} below 1, nothing is fetched ahead: the operating system or a
   * single stream does the reading.
   *
   * @param fileObject the file to read
   * @param offset the first byte to read
   * @param readAheadEnd how far to fetch ahead; past it a block is fetched only when it is reached
   * @param blocks how many blocks to keep in flight; below 1 reads without fetching ahead
   * @return a stream positioned at the offset
   * @throws IOException if the file can't be opened
   */
  public static InputStream getReadAheadInputStream(
      FileObject fileObject, long offset, long readAheadEnd, int blocks) throws IOException {
    if ("file".equals(fileObject.getName().getScheme())) {
      return offset == 0 ? getInputStream(fileObject) : getInputStream(fileObject, offset);
    }
    if (blocks < 1 || !supportsRangeRead(fileObject)) {
      return getInputStream(fileObject, offset);
    }
    long size = fileObject.getContent().getSize();
    return new ReadAheadInputStream(
        fileObject, size, offset, readAheadEnd, getReadBlockSize(fileObject), blocks);
  }

  /** The stream of a random-access content at its position; closing it closes the content too. */
  private static final class RandomAccessInputStream extends FilterInputStream {
    private final RandomAccessContent content;

    RandomAccessInputStream(RandomAccessContent content) throws IOException {
      super(content.getInputStream());
      this.content = content;
    }

    @Override
    public void close() throws IOException {
      try {
        super.close();
      } finally {
        content.close();
      }
    }
  }

  public static InputStream getInputStream(String vfsFilename) throws HopFileException {
    try {
      FileObject fileObject = getFileObject(vfsFilename);

      return getInputStream(fileObject);
    } catch (IOException e) {
      throw new HopFileException(e);
    }
  }

  /**
   * @see #getInputStream(String)
   */
  public static InputStream getInputStream(String vfsFilename, IVariables variables)
      throws HopFileException {
    bootstrapWith(variables);
    return getInputStream(vfsFilename);
  }

  public static OutputStream getOutputStream(FileObject fileObject, boolean append)
      throws IOException {
    FileObject parent = fileObject.getParent();
    if (parent != null && !parent.exists()) {
      throw new IOException(
          BaseMessages.getString(
              PKG, "HopVFS.Exception.ParentDirectoryDoesNotExist", getFriendlyURI(parent)));
    }
    try {
      // Temporary work-around for VFS-807 bug (can be removed after 2.9.0)
      //
      if (fileObject.exists() && !append) {
        // Content was not removed at the trailing end of the file
        // Se we're going to delete the file first in this scenario
        //
        fileObject.delete();
      }
      fileObject.createFile();
      FileContent content = fileObject.getContent();
      return content.getOutputStream(append);
    } catch (FileSystemException e) {
      // Perhaps if it's a local file, we can retry using the standard
      // File object. This is because on Windows there is a bug in VFS.
      //
      if (fileObject instanceof LocalFile) {
        try {
          String filename = getFilename(fileObject);
          return new FileOutputStream(new File(filename), append);
        } catch (Exception e2) {
          throw e; // throw the original exception: hide the retry.
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * @see #getOutputStream(String, boolean)
   */
  public static OutputStream getOutputStream(
      String vfsFilename, boolean append, IVariables variables) throws HopFileException {
    bootstrapWith(variables);
    return getOutputStream(vfsFilename, append);
  }

  public static OutputStream getOutputStream(String vfsFilename, boolean append)
      throws HopFileException {
    try {
      FileObject fileObject = getFileObject(vfsFilename);
      return getOutputStream(fileObject, append);
    } catch (IOException e) {
      throw new HopFileException(e);
    }
  }

  /**
   * Move a file or a folder, also when the source and the destination sit on two different file
   * systems of the operating system.
   *
   * <p>{@link FileObject#moveTo(FileObject)} only copies and deletes when the two files belong to
   * two different VFS file systems. Two local folders are one and the same VFS file system
   * whichever disks they're on, so it always picks a rename, and a rename across a mount point is
   * exactly what the operating system refuses. Everything in Hop that moves a file to a folder the
   * user picked has to go through here, or it breaks the moment those two folders are two different
   * mounts. See <a href="https://github.com/apache/hop/issues/5936">issue #5936</a>.
   *
   * @param source the file or folder to move
   * @param destination where to move it to
   * @throws FileSystemException when the move failed. When the copy which follows a failed rename
   *     fails as well, this is the original rename failure with the copy failure suppressed.
   */
  public static void moveFile(FileObject source, FileObject destination)
      throws FileSystemException {
    try {
      source.moveTo(destination);
    } catch (FileSystemException renameFailed) {
      try {
        // SELECT_ALL rather than SELECT_SELF: a folder has to arrive with its children.
        destination.copyFrom(source, Selectors.SELECT_ALL);
        source.deleteAll();
      } catch (FileSystemException copyFailed) {
        renameFailed.addSuppressed(copyFailed);
        throw renameFailed;
      }
    }
  }

  /**
   * Put a file in the place of another one, or where there is none yet.
   *
   * <p>On a local disk that takes one step: somebody who reads the destination at that moment gets
   * the old file or the new one. A move deletes the destination first, so there is no file for a
   * moment. Other file systems can only do that.
   *
   * @param source the new file, on the same disk
   * @param destination the file it takes the place of
   */
  public static void replaceFile(FileObject source, FileObject destination)
      throws FileSystemException {
    if (source instanceof LocalFile && destination instanceof LocalFile) {
      try {
        Files.move(
            source.getPath(),
            destination.getPath(),
            StandardCopyOption.REPLACE_EXISTING,
            StandardCopyOption.ATOMIC_MOVE);
        // VFS remembers what it knew of them
        source.refresh();
        destination.refresh();
        return;
      } catch (IOException | IllegalArgumentException e) {
        // Such as on Windows, when somebody has the destination open, or a name that is no path
      }
    }
    moveFile(source, destination);
  }

  /**
   * Utility to normalize file name depending on OS.
   *
   * <p>On Window clean some situation where {@code c:/project/\workflow.hwf} is normalized to
   * {@code c:\project\workflow.hwf}
   */
  public static String normalize(String filename) throws HopFileException {
    return getFilename(getFileObject(filename));
  }

  /**
   * Replace backslashes with forward slashes.
   *
   * <p>Windows file dialogs and {@link #getFilename(FileObject)} emit {@code \}. JAAS {@code
   * keyTab} / {@code java.security.krb5.conf} treat backslash as an escape ({@code C:\Users} is not
   * a path), and VFS prefers {@code /}. Java {@code File} accepts forward slashes on Windows.
   *
   * @param filename a local path, VFS URI, or {@code null}
   * @return the same string with {@code \} replaced by {@code /}, or {@code null} if the input was
   */
  public static String separatorsToUnix(String filename) {
    if (filename == null || filename.indexOf('\\') < 0) {
      return filename;
    }
    return filename.replace('\\', '/');
  }

  /**
   * Get the local filename or URI of a file object.
   *
   * @param fileObject the file object, may be null (for example the parent of a file system root)
   * @return the filename, or null when the file object is null
   */
  public static String getFilename(FileObject fileObject) {
    if (fileObject == null) {
      return null;
    }
    FileName fileName = fileObject.getName();
    String root = fileName.getRootURI();
    if (!root.startsWith(CONST_FILE_2)) {
      return fileName.getURI(); // nothing we can do about non-normal files.
    }
    if (root.startsWith("file:////")) {
      return fileName.getURI(); // we'll see 4 forward slashes for a windows/smb network share
    }
    if (root.endsWith(":/")) { // Windows
      root = root.substring(8, 10);
    } else { // *nix & OSX
      root = "";
    }
    String fileString = root + fileName.getPath();
    if (!"/".equals(Const.FILE_SEPARATOR)) {
      fileString = Const.replace(fileString, "/", Const.FILE_SEPARATOR);
    }
    return fileString;
  }

  public static String getFriendlyURI(String filename) {
    if (filename == null) {
      return null;
    }
    String friendlyName;
    try {
      friendlyName = getFriendlyURI(HopVfs.getFileObject(filename));
    } catch (Exception e) {
      // unable to get a friendly name from VFS object.
      // Cleanse name of pwd before returning
      friendlyName = cleanseFilename(filename);
    }
    return friendlyName;
  }

  /**
   * @see #getFriendlyURI(String)
   */
  public static String getFriendlyURI(String filename, IVariables variables) {
    bootstrapWith(variables);
    return getFriendlyURI(filename);
  }

  public static String getFriendlyURI(FileObject fileObject) {
    return fileObject.getName().getFriendlyURI();
  }

  /**
   * Creates a file using "java.io.tmpdir" directory
   *
   * @param prefix - file name
   * @param suffix - file extension
   * @return FileObject
   * @throws HopFileException
   */
  public static FileObject createTempFile(String prefix, Suffix suffix) throws HopFileException {
    return createTempFile(prefix, suffix.ext, TEMP_DIR);
  }

  /**
   * @param prefix - file name
   * @param suffix - file extension
   * @param directory - directory where file will be created
   * @return FileObject
   * @throws HopFileException
   */
  public static synchronized FileObject createTempFile(
      String prefix, String suffix, String directory) throws HopFileException {
    try {
      FileObject fileObject;
      do {
        // Temporary files are always stored locally.
        // No other schemes besides file:// make sense
        //
        String baseUrl;
        if (directory.contains("://")) {
          baseUrl = directory;
        } else {
          File directoryFile = new File(directory);
          baseUrl = CONST_FILE + directoryFile.getAbsolutePath();
        }

        // Build temporary file name using UUID to ensure uniqueness. Old mechanism would fail using
        // Sort Rows (for example)
        // when there multiple nodes with multiple JVMs on each node. In this case, the temp file
        // names would end up being
        // duplicated which would cause the sort to fail.
        //
        String filename = baseUrl + "/" + prefix + "_" + UUID.randomUUID() + suffix;

        fileObject = getFileObject(filename);
      } while (fileObject.exists());
      return fileObject;
    } catch (IOException e) {
      throw new HopFileException(e);
    }
  }

  /**
   * @param prefix - file name
   * @param suffix - file extension
   * @param directory - directory where file will be created
   * @param variables the variables to bootstrap the metadata driven providers with, in case nothing
   *     did that yet
   * @return FileObject
   * @throws HopFileException
   * @see #createTempFile(String, String, String)
   */
  public static FileObject createTempFile(
      String prefix, String suffix, String directory, IVariables variables)
      throws HopFileException {
    bootstrapWith(variables);
    return createTempFile(prefix, suffix, directory);
  }

  public static Comparator<FileObject> getComparator() {
    return (o1, o2) -> {
      String filename1 = getFilename(o1);
      String filename2 = getFilename(o2);
      return filename1.compareTo(filename2);
    };
  }

  /**
   * Check if filename starts with one of the known protocols like file: zip: ram: smb: jar: etc. If
   * yes, return true otherwise return false
   *
   * @param vfsFileName
   * @return boolean
   */
  public static boolean startsWithScheme(String vfsFileName, IVariables variables) {
    bootstrapWith(variables);
    // The schemes that apply are the ones of the namespace these variables resolve files in: the
    // named connections of an export, or of a Hop Web session, are not on the process manager.
    return startsWithScheme(vfsFileName, getFileSystemManager(variables));
  }

  /**
   * Check if filename starts with one of the known protocols like file: zip: ram: smb: jar: etc. If
   * yes, return true otherwise return false
   *
   * @param vfsFileName
   * @return boolean
   */
  public static boolean startsWithScheme(String vfsFileName) {
    // Nothing to go on but the thread: the namespace of the execution running on it, if any.
    DefaultFileSystemManager namespaceManager = managerOf(HopVfsNamespaces.getCurrent());
    return startsWithScheme(
        vfsFileName, namespaceManager == null ? getFileSystemManager() : namespaceManager);
  }

  private static boolean startsWithScheme(String vfsFileName, DefaultFileSystemManager fsManager) {
    boolean found = false;
    String[] schemes = fsManager.getSchemes();
    for (String scheme : schemes) {
      if (vfsFileName.startsWith(scheme + ":")) {
        found = true;
        break;
      }
    }

    return found;
  }

  /**
   * Check if a filename is an absolute path and therefore should not have a base/relative folder
   * prepended. This recognises:
   *
   * <ul>
   *   <li>Tilde paths pointing to user home ({@code ~}, {@code ~/path}, {@code ~\path})
   *   <li>VFS URIs with a scheme, e.g. {@code file:///...}, {@code s3://...}, {@code hdfs://...}
   *   <li>POSIX absolute paths ({@code /...})
   *   <li>Windows UNC paths ({@code \\host\share})
   *   <li>Windows drive-letter paths ({@code C:\...} / {@code C:/...})
   * </ul>
   *
   * @param filename the (unresolved) filename to check
   * @return true if the filename is an absolute path
   */
  public static boolean isAbsolutePath(String filename) {
    if (filename == null || filename.isEmpty()) {
      return false;
    }
    String stripped = filename;
    if (stripped.startsWith(CONST_FILE)) {
      stripped = stripped.substring(CONST_FILE.length());
    } else if (stripped.startsWith(CONST_FILE_2)) {
      stripped = stripped.substring(CONST_FILE_2.length());
    }
    // A path starting with tilde (home directory): ~, ~/, ~\
    if (stripped.equals("~") || stripped.startsWith("~/") || stripped.startsWith("~\\")) {
      return true;
    }
    // A VFS URI with a scheme, e.g. file:///, s3://, hdfs://, ...
    if (filename.contains("://")) {
      return true;
    }
    // POSIX absolute path or Windows UNC path (\\host\share)
    if (filename.startsWith("/") || filename.startsWith("\\")) {
      return true;
    }
    // Windows drive-letter absolute path: C:\... or C:/...
    return filename.length() >= 3
        && Character.isLetter(filename.charAt(0))
        && filename.charAt(1) == ':'
        && (filename.charAt(2) == '/' || filename.charAt(2) == '\\');
  }

  /**
   * Find files with a specific extension in the specified folder and optionally
   *
   * @param folder The folder to search in
   * @param extension The extension of null if you want all files
   * @param includeSubFolders True if you want to search sub-folders as well.
   * @return The list of files found
   * @throws Exception
   */
  public static final List<FileObject> findFiles(
      FileObject folder, String extension, boolean includeSubFolders) throws Exception {
    List<FileObject> files = new ArrayList<>();

    for (FileObject child : folder.getChildren()) {
      if (child.isFolder() && includeSubFolders) {
        files.addAll(findFiles(child, extension, true));
      } else {
        if (StringUtils.isEmpty(extension)
            || extension.equalsIgnoreCase(child.getName().getExtension())) {
          files.add(child);
        }
      }
    }

    return files;
  }

  /**
   * @see StandardFileSystemManager#freeUnusedResources()
   */
  public static synchronized void freeUnusedResources() {
    if (fsm != null) {
      fsm.freeUnusedResources();
    }
  }

  /**
   * Let go of the file systems nobody is using any more in the namespace these variables resolve
   * files in.
   *
   * <p>Use this rather than {@link #freeUnusedResources()} at the end of an execution: an execution
   * carrying its own metadata resolved its files in a namespace of its own, and those are the file
   * systems it is done with. The process wide manager belongs to whoever else is in this JVM.
   *
   * @param variables the variables of the execution that just ended
   */
  public static void freeUnusedResources(IVariables variables) {
    HopVfsNamespace namespace = HopVfsNamespaces.resolve(variables);
    if (namespace != null) {
      namespace.freeUnusedResources();
      return;
    }
    freeUnusedResources();
  }

  /**
   * Read the named VFS connections again for whoever these variables belong to, after one of them
   * was added or changed.
   *
   * <p>Use this rather than {@link #reset()} from anything that belongs to one project, one session
   * or one execution - saving a connection in its editor, switching project. {@link #reset()}
   * empties the whole JVM, which in Hop Web means one user's save invalidating every open file of
   * everyone else.
   *
   * @param variables the variables of whoever changed a connection
   */
  public static void refresh(IVariables variables) {
    try {
      if (HopVfsNamespaces.refresh(variables)) {
        return;
      }
    } catch (Exception e) {
      // Deliberately not falling back to reset(): the caller has a namespace of its own, which
      // means tenants share this JVM, and emptying it for all of them is the very thing this
      // avoids. Their connections stay as they were until the next attempt.
      LogChannel.GENERAL.logError(
          "Error re-reading the named VFS connections of this caller. They are unchanged.", e);
      return;
    }
    if (HopVfsNamespaces.isIsolated()) {
      LogChannel.GENERAL.logDebug(
          "No VFS namespace to re-read the named connections for. The process wide file system "
              + "manager is left alone: other sessions are using it.");
      return;
    }
    // What they resolve files in is the process wide manager.
    reset();
  }

  /**
   * Throw away the process wide file system manager and everything in it, so the next use builds it
   * again. Every file object anywhere in the JVM stops working, so keep this for process level
   * events - starting a client, starting a worker. Everything else wants {@link
   * #refresh(IVariables)}.
   */
  public static synchronized void reset() {
    HopVfsNamespaces.reset();
    defaultNamespaceProvider = null;
    if (fsm != null) {
      fsm.freeUnusedResources();
      fsm.close();
      fsm = null;
    }
    namedProvidersRegistered = false;
    registeringNamedProviders = false;
  }

  public enum Suffix {
    ZIP(".zip"),
    TMP(".tmp"),
    JAR(".jar");

    private final String ext;

    Suffix(String ext) {
      this.ext = ext;
    }
  }
}
