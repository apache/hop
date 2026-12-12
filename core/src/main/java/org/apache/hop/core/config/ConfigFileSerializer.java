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

package org.apache.hop.core.config;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.vfs.HopVfs;

public class ConfigFileSerializer implements IHopConfigSerializer {

  /**
   * One read-write lock per configuration file, shared by every serializer in this JVM. Windows
   * will not replace a file that anyone has open, nor one another thread is replacing at the same
   * moment, so within one process reads and saves of a file take turns. Fair, so a steady stream of
   * readers cannot hold a save off forever. Handles held by other processes are covered by {@link
   * #replace}'s retries.
   */
  private static final Map<Path, ReadWriteLock> LOCKS = new ConcurrentHashMap<>();

  /** How long a replace keeps retrying while Windows reports the file as in use. */
  private static final long REPLACE_RETRY_MILLIS = 2_000;

  /**
   * A URI scheme such as {@code file:}, {@code s3:} or {@code ram:}. Two characters at least, so a
   * Windows drive letter ({@code C:\hop}) stays a path.
   */
  private static final Pattern URI_SCHEME = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]+):");

  @Override
  public void writeToFile(String filename, Map<String, Object> configMap) throws HopException {
    try {
      ObjectMapper objectMapper = HopJson.newMapper();

      // Add option to indent arrays in the pretty printer
      DefaultPrettyPrinter prettyPrinter = new DefaultPrettyPrinter();
      prettyPrinter.indentArraysWith(DefaultIndenter.SYSTEM_LINEFEED_INSTANCE);

      String niceJson = objectMapper.writer(prettyPrinter).writeValueAsString(configMap);
      byte[] content = niceJson.getBytes(StandardCharsets.UTF_8);

      Path localFile = localPath(filename);
      if (localFile == null) {
        writeThroughVfs(filename, content);
      } else {
        writeAtomically(localFile, content);
      }
    } catch (Exception e) {
      throw new HopException("Error writing to Hop configuration file : " + filename, e);
    }
  }

  /**
   * Write the configuration next to where it belongs and move it into place in one step.
   *
   * <p>The configuration used to be written to {@code <name>.new} and moved over the real file,
   * with the real file supposedly kept as {@code <name>.old} first. That never happened: {@code
   * canRenameTo} asks whether a rename is possible, it does not perform one, so there was no backup
   * - only a moment where the configuration existed under neither name. Two writers made it worse,
   * because both used those same two fixed names and tripped over each other's temporary file,
   * which is what Hop Web sessions saving at the same time ran into.
   *
   * <p>A temporary file of its own per write and a single move settle both: nobody shares a
   * temporary name, and a reader sees either the previous configuration or the new one.
   */
  private void writeAtomically(Path file, byte[] content) throws Exception {
    Path key = lockKey(file);
    Lock lock = lockFor(key).writeLock();
    lock.lock();
    try {
      writeAtomicallyLocked(key, content);
    } finally {
      lock.unlock();
    }
  }

  private static Path lockKey(Path file) {
    return file.toAbsolutePath().normalize();
  }

  private static ReadWriteLock lockFor(Path key) {
    return LOCKS.computeIfAbsent(key, k -> new ReentrantReadWriteLock(true));
  }

  private void writeAtomicallyLocked(Path file, byte[] content) throws Exception {
    // The file is absolute and normalized (see lockKey), so only a file system root has no parent.
    Path folder = file.getParent();
    if (folder == null) {
      throw new IOException("Unable to write a configuration file to file system root " + file);
    }
    Files.createDirectories(folder);
    // In the same folder as the file itself: a move is only atomic within one file store.
    // Not Files.createTempFile: that always creates the file as rw-------, and the move would
    // hand those permissions to the configuration, locking out every other user sharing it.
    Path temporary =
        Files.createFile(folder.resolve(file.getFileName() + "." + UUID.randomUUID() + ".tmp"));
    try {
      // Permissions before content: a 600 configuration must never sit readable under the umask,
      // not even for the moment between the write and the move, or after a save that dies there.
      keepPermissions(file, temporary);
      Files.write(temporary, content);
      replace(temporary, file);
    } finally {
      // Only ever there when the move did not happen; leaving those behind would fill the
      // configuration folder with the leftovers of every failed save.
      Files.deleteIfExists(temporary);
    }
  }

  /**
   * Move the temporary file over the configuration in one step.
   *
   * <p>Windows refuses to replace a file that is open - by another process, a virus scanner, the
   * search indexer - and says so with an access denied or sharing violation. Readers in this
   * process are kept out by the lock; the others hold their handles for milliseconds, so the
   * replace is retried for a while rather than failing the save. What is not done any more is
   * falling back to a plain move on every error: on Windows that deletes the configuration first
   * and moves the new one in after, so a concurrent writer found no file at all, and a reader found
   * none either.
   */
  private static void replace(Path temporary, Path file) throws IOException {
    long deadline = System.currentTimeMillis() + REPLACE_RETRY_MILLIS;
    long pause = 5;
    while (true) {
      try {
        Files.move(
            temporary, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        return;
      } catch (AtomicMoveNotSupportedException notSupported) {
        // Not every file store can do it. Still better than writing the file in place.
        Files.move(temporary, file, StandardCopyOption.REPLACE_EXISTING);
        return;
      } catch (NoSuchFileException e) {
        // The temporary file is ours alone; if it is gone, retrying will not bring it back.
        throw e;
      } catch (IOException inUse) {
        if (System.currentTimeMillis() + pause > deadline) {
          throw inUse;
        }
        try {
          Thread.sleep(pause);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw inUse;
        }
        pause = Math.min(pause * 2, 100);
      }
    }
  }

  /**
   * Give the new file the permissions of the configuration it replaces, so a file an administrator
   * made group-writable for several users stays that way whoever saves it. A new configuration
   * keeps the permissions the umask gave it.
   */
  private static void keepPermissions(Path file, Path temporary) throws IOException {
    if (!Files.exists(file)) {
      return;
    }
    try {
      Files.setPosixFilePermissions(temporary, Files.getPosixFilePermissions(file));
    } catch (UnsupportedOperationException notPosix) {
      // Windows and other non-POSIX file stores: nothing to carry over.
    }
  }

  /** The same, for a configuration that does not live on this machine. */
  private void writeThroughVfs(String filename, byte[] content) throws Exception {
    FileObject temporary = HopVfs.getFileObject(filename + "." + UUID.randomUUID() + ".tmp");
    try {
      try (OutputStream outputStream = HopVfs.getOutputStream(temporary, false)) {
        outputStream.write(content);
      }
      HopVfs.moveFile(temporary, HopVfs.getFileObject(filename));
    } finally {
      if (temporary.exists()) {
        temporary.delete();
      }
    }
  }

  /**
   * The file as a local path, or null when it is somewhere only VFS can reach.
   *
   * <p>Decided on the name Hop was given rather than on what VFS makes of it: a location like
   * {@code s3://bucket/hop-config.json} or {@code ram:/hop-config.json} is a perfectly valid
   * relative path on Linux, and would quietly be read from and written to a folder called "s3:". A
   * {@code file:} URI is local, but only once converted: as a plain path {@code
   * file:/opt/hop/hop-config.json} is that same kind of relative folder, and would read as an empty
   * configuration.
   */
  private static Path localPath(String filename) {
    if (filename == null) {
      return null;
    }
    Matcher scheme = URI_SCHEME.matcher(filename);
    if (scheme.find()) {
      return "file".equalsIgnoreCase(scheme.group(1)) ? fileUriPath(filename) : null;
    }
    try {
      return Paths.get(filename);
    } catch (InvalidPathException e) {
      return null;
    }
  }

  /** The local path VFS resolves a {@code file:} name to, or null to leave the file to VFS. */
  private static Path fileUriPath(String filename) {
    try {
      return HopVfs.getFileObject(filename).getPath();
    } catch (Exception e) {
      return null;
    }
  }

  @Override
  public Map<String, Object> readFromFile(String filename) throws HopException {
    try {
      Path localFile = localPath(filename);
      if (localFile != null) {
        return readLocal(localFile);
      }
      FileObject file = HopVfs.getFileObject(filename);
      if (!file.exists()) {
        // Just an empty config map.
        //
        return new HashMap<>();
      }
      ObjectMapper objectMapper = HopJson.newMapper();
      TypeReference<HashMap<String, Object>> typeRef = new TypeReference<>() {};
      try (InputStream inputStream = HopVfs.getInputStream(file)) {
        return objectMapper.readValue(inputStream, typeRef);
      }
    } catch (Exception e) {
      throw new HopException("Error reading Hop configuration file " + filename, e);
    }
  }

  /**
   * Read a local configuration under the file's read lock, so a save in this process waits for the
   * read to finish instead of failing on Windows because the file is open. Through NIO rather than
   * VFS, which opens local files without delete sharing and so blocks other processes more.
   */
  private static Map<String, Object> readLocal(Path file) throws IOException {
    Lock lock = lockFor(lockKey(file)).readLock();
    lock.lock();
    try {
      return readLocalLocked(file);
    } finally {
      lock.unlock();
    }
  }

  private static Map<String, Object> readLocalLocked(Path file) throws IOException {
    if (!Files.exists(file)) {
      // Just an empty config map.
      return new HashMap<>();
    }
    ObjectMapper objectMapper = HopJson.newMapper();
    TypeReference<HashMap<String, Object>> typeRef = new TypeReference<>() {};
    try (InputStream inputStream = Files.newInputStream(file)) {
      return objectMapper.readValue(inputStream, typeRef);
    } catch (NoSuchFileException replacedMeanwhile) {
      // Gone between the check and the open: the same as not there.
      return new HashMap<>();
    }
  }
}
