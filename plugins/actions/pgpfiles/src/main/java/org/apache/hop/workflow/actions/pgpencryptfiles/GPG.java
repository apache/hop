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

package org.apache.hop.workflow.actions.pgpencryptfiles;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;

/** This defines a GnuPG wrapper class. */
public class GPG {
  private static final String CONST_BATCH = "--batch";
  private static final String CONST_SIGN = "--sign";
  private static final String CONST_OUTPUT = "--output";
  private static final String CONST_ENCRYPT = "--encrypt";

  private static final Class<?> PKG = ActionPGPEncryptFiles.class;

  private final ILogChannel log;

  /** Options prepended when GnuPG reads the data to process from stdin instead of a file. */
  private static final List<String> GNU_PG_COMMAND = List.of(CONST_BATCH, "--armor");

  /** Options prepended to the file based operations. */
  private static final List<String> BATCH_YES = List.of(CONST_BATCH, "--yes");

  /**
   * Ends GnuPG's option parsing. Everything after it is a file operand, so a name that starts with
   * a dash is opened rather than read as a switch. Scanned folders decide these names, and a
   * relative one such as {@code -o} or {@code --status-fd} is a legal filename.
   */
  private static final String END_OF_OPTIONS = "--";

  /** gpg program location */
  private String gpgexe = "/usr/local/bin/gpg";

  /** temporary file create when running command */
  private File tmpFile;

  /** Reads an output stream from an external process. Implemented as a thread. */
  class ProcessStreamReader extends Thread {
    StringBuilder stream;
    InputStreamReader in;

    static final int BUFFER_SIZE = 1024;

    /**
     * Creates new ProcessStreamReader object.
     *
     * @param in
     */
    ProcessStreamReader(InputStream in) {
      super();

      this.in = new InputStreamReader(in);

      this.stream = new StringBuilder();
    }

    @Override
    public void run() {
      try {
        int read;
        char[] c = new char[BUFFER_SIZE];

        while ((read = in.read(c, 0, BUFFER_SIZE - 1)) > 0) {
          stream.append(c, 0, read);
          if (read < BUFFER_SIZE - 1) {
            break;
          }
        }
      } catch (IOException io) {
        // Ignore read errors
      }
    }

    String getString() {
      return stream.toString();
    }
  }

  /**
   * Constructs a new GnuPG
   *
   * @param gpgFilename gpg program location
   * @param logInterface ILogChannel
   * @throws HopException
   */
  public GPG(String gpgFilename, ILogChannel logInterface, IVariables variables)
      throws HopException {
    this.log = logInterface;
    this.gpgexe = gpgFilename;
    // Let's check GPG filename
    if (Utils.isEmpty(getGpgExeFile())) {
      // No filename specified
      throw new HopException(BaseMessages.getString(PKG, "GPG.GPGFilenameMissing"));
    }
    // We have a filename, we need to check
    FileObject file = null;
    try {
      file = HopVfs.getFileObject(getGpgExeFile(), variables);

      if (!file.exists()) {
        throw new HopException(
            BaseMessages.getString(PKG, "GPG.GPGFilenameNotFound", getGpgExeFile()));
      }
      // The file exists
      if (!file.getType().equals(FileType.FILE)) {
        throw new HopException(BaseMessages.getString(PKG, "GPG.GPGNotAFile", getGpgExeFile()));
      }

      // Ok we have a real file
      // Get the local filename
      this.gpgexe = HopVfs.getFilename(file);

    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "GPG.ErrorCheckingGPGFile", getGpgExeFile()), e);
    } finally {
      try {
        if (file != null) {
          file.close();
        }
      } catch (Exception e) {
        // Ignore close errors
      }
    }
  }

  /**
   * Returns GPG program location
   *
   * @return GPG filename
   */
  public String getGpgExeFile() {
    return this.gpgexe;
  }

  /**
   * Runs GnuPG external program.
   *
   * <p>The arguments are handed to the process as a list, never as a single command line: they are
   * passed to GnuPG verbatim and are never interpreted by a shell. Filenames reach this method from
   * directory scans, so any character a filesystem accepts has to survive unchanged.
   *
   * @param args command line arguments
   * @param inputStr data written to the standard input of the process, or null. This is the
   *     passphrase for every caller except {@link #encrypt(String, String)}, which puts the data to
   *     encrypt there instead.
   * @param fileMode when false, {@code --batch --armor} is prepended to the argument list
   * @return result
   * @throws HopException
   */
  private String execGnuPG(List<String> args, String inputStr, boolean fileMode)
      throws HopException {
    Process p;
    List<String> command = new ArrayList<>();
    command.add(getGpgExeFile());
    if (!fileMode) {
      command.addAll(GNU_PG_COMMAND);
    }
    command.addAll(args);

    if (log.isDebug()) {
      // Secrets are handed to GnuPG over stdin, so the argument list is safe to log.
      log.logDebug(BaseMessages.getString(PKG, "GPG.RunningCommand", String.join(" ", command)));
    }
    String retval;

    try {
      p = new ProcessBuilder(command).start();
    } catch (IOException io) {
      throw new HopException(BaseMessages.getString(PKG, "GPG.IOException"), io);
    }

    ProcessStreamReader psrStdOut = new ProcessStreamReader(p.getInputStream());
    ProcessStreamReader psrStdErr = new ProcessStreamReader(p.getErrorStream());
    psrStdOut.start();
    psrStdErr.start();
    // Standard input is closed either way: without data on it GnuPG must see end of file rather
    // than wait for input that is never coming.
    BufferedWriter out = new BufferedWriter(new OutputStreamWriter(p.getOutputStream()));
    try {
      if (inputStr != null) {
        out.write(inputStr);
      }
    } catch (IOException io) {
      throw new HopException(BaseMessages.getString(PKG, "GPG.ExceptionWrite"), io);
    } finally {
      try {
        out.close();
      } catch (Exception e) {
        // Ignore: GnuPG may have exited already.
      }
    }

    try {
      p.waitFor();

      psrStdOut.join();
      psrStdErr.join();
    } catch (InterruptedException i) {
      Thread.currentThread().interrupt();
      throw new HopException(BaseMessages.getString(PKG, "GPG.ExceptionWait"), i);
    }

    try {
      if (p.exitValue() != 0) {
        throw new HopException(
            BaseMessages.getString(PKG, "GPG.Exception.ExistStatus", psrStdErr.getString()));
      }
    } catch (IllegalThreadStateException itse) {
      throw new HopException(
          BaseMessages.getString(PKG, "GPG.ExceptionillegalThreadStateException"), itse);
    } finally {
      p.destroy();
    }

    retval = psrStdOut.getString();

    return retval;
  }

  /**
   * Asks GnuPG to read the passphrase from standard input.
   *
   * <p>On the command line a passphrase is readable by every other user on the machine through the
   * process table, so it travels over stdin instead. GnuPG 2.1 and later ignore a passphrase given
   * this way unless the loopback pinentry is requested as well: without it the agent tries to
   * prompt and the operation fails with "Inappropriate ioctl for device".
   *
   * @param args argument list to append to
   */
  private static void addPassPhraseFromStdin(List<String> args) {
    args.add("--pinentry-mode");
    args.add("loopback");
    args.add("--passphrase-fd");
    args.add("0");
  }

  /**
   * Adds the recipient the data is encrypted to.
   *
   * <p>An empty user ID is refused rather than omitted. GnuPG would fall back to whatever {@code
   * default-recipient} or {@code encrypt-to} is configured in {@code gpg.conf}, so the data would
   * be sealed to a key nobody named and the caller would have no way to tell.
   *
   * @param args argument list to append to
   * @param userID the recipient key, required
   */
  private static void addRecipient(List<String> args, String userID) throws HopException {
    if (Utils.isEmpty(userID)) {
      throw new HopException(BaseMessages.getString(PKG, "GPG.UserIDMissing"));
    }
    args.add("-r");
    args.add(userID);
  }

  /**
   * Adds the key that signs.
   *
   * <p>Unlike the recipient, an empty local user is omitted rather than refused. GnuPG then picks
   * the key named by {@code default-key} in {@code gpg.conf}, or the first usable secret key, which
   * is what every caller got before the option existed.
   *
   * @param args argument list to append to
   * @param localUser the signing key, optional
   */
  private static void addLocalUser(List<String> args, String localUser) {
    if (!Utils.isEmpty(localUser)) {
      args.add("-u");
      args.add(localUser);
    }
  }

  /** Arguments for signing the given file with a passphrase supplied over stdin. */
  private static List<String> signArgs(String filename, String localUser) {
    List<String> args = new ArrayList<>();
    addPassPhraseFromStdin(args);
    addLocalUser(args, localUser);
    args.add(CONST_SIGN);
    args.add(END_OF_OPTIONS);
    args.add(filename);
    return args;
  }

  /** Arguments for decrypting the given file with a passphrase supplied over stdin. */
  private static List<String> decryptArgs(String filename) {
    List<String> args = new ArrayList<>();
    addPassPhraseFromStdin(args);
    args.add("--decrypt");
    args.add(END_OF_OPTIONS);
    args.add(filename);
    return args;
  }

  /**
   * Decrypt a file
   *
   * @param cryptedFilename crypted filename
   * @param passPhrase passphrase for the personal private key to sign with
   * @param decryptedFilename decrypted filename
   * @throws HopException
   */
  public void decryptFile(
      FileObject cryptedFilename, String passPhrase, FileObject decryptedFilename)
      throws HopException {

    decryptFile(
        HopVfs.getFilename(cryptedFilename), passPhrase, HopVfs.getFilename(decryptedFilename));
  }

  /**
   * Decrypt a file
   *
   * @param cryptedFilename crypted filename
   * @param passPhrase passphrase for the personal private key to sign with
   * @param decryptedFilename decrypted filename
   * @throws HopException
   */
  public void decryptFile(String cryptedFilename, String passPhrase, String decryptedFilename)
      throws HopException {

    try {
      List<String> args = new ArrayList<>(BATCH_YES);
      boolean withPassPhrase = !Utils.isEmpty(passPhrase);
      if (withPassPhrase) {
        addPassPhraseFromStdin(args);
      }
      args.add(CONST_OUTPUT);
      args.add(decryptedFilename);
      args.add("--decrypt");
      args.add(END_OF_OPTIONS);
      args.add(cryptedFilename);

      execGnuPG(args, withPassPhrase ? passPhrase : null, true);

    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * Encrypt a file
   *
   * @param filename file to encrypt
   * @param userID specific user id key, required: encrypting without one would let GnuPG fall back
   *     to the default recipient in gpg.conf
   * @param cryptedFilename crypted filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void encryptFile(
      FileObject filename, String userID, FileObject cryptedFilename, boolean asciiMode)
      throws HopException {
    encryptFile(
        HopVfs.getFilename(filename), userID, HopVfs.getFilename(cryptedFilename), asciiMode);
  }

  /**
   * Encrypt a file
   *
   * @param filename file to encrypt
   * @param userID specific user id key, required: encrypting without one would let GnuPG fall back
   *     to the default recipient in gpg.conf
   * @param cryptedFilename crypted filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void encryptFile(String filename, String userID, String cryptedFilename, boolean asciiMode)
      throws HopException {
    try {
      List<String> args = new ArrayList<>(BATCH_YES);
      if (asciiMode) {
        args.add("-a");
      }
      addRecipient(args, userID);
      args.add(CONST_OUTPUT);
      args.add(cryptedFilename);
      args.add(CONST_ENCRYPT);
      args.add(END_OF_OPTIONS);
      args.add(filename);

      execGnuPG(args, null, true);

    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * Sign and encrypt a file, letting GnuPG choose the signing key.
   *
   * @deprecated use {@link #signAndEncryptFile(FileObject, String, String, FileObject, boolean)},
   *     which names the signing key as well as the recipient.
   */
  @Deprecated(since = "2.20")
  public void signAndEncryptFile(
      FileObject file, String userID, FileObject cryptedFile, boolean asciiMode)
      throws HopException {
    signAndEncryptFile(file, userID, null, cryptedFile, asciiMode);
  }

  /**
   * Sign and encrypt a file
   *
   * @param file file to encrypt
   * @param userID specific user id key, required: encrypting without one would let GnuPG fall back
   *     to the default recipient in gpg.conf
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param cryptedFile crypted filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void signAndEncryptFile(
      FileObject file, String userID, String localUser, FileObject cryptedFile, boolean asciiMode)
      throws HopException {
    signAndEncryptFile(file, userID, localUser, null, cryptedFile, asciiMode);
  }

  /**
   * Sign and encrypt a file.
   *
   * @param passPhrase passphrase of the signing key, or empty when that key has none. It is written
   *     to GnuPG's standard input, never placed on the command line.
   */
  public void signAndEncryptFile(
      FileObject file,
      String userID,
      String localUser,
      String passPhrase,
      FileObject cryptedFile,
      boolean asciiMode)
      throws HopException {
    signAndEncryptFile(
        HopVfs.getFilename(file),
        userID,
        localUser,
        passPhrase,
        HopVfs.getFilename(cryptedFile),
        asciiMode);
  }

  /**
   * Sign and encrypt a file, letting GnuPG choose the signing key.
   *
   * @deprecated use {@link #signAndEncryptFile(String, String, String, String, boolean)}, which
   *     names the signing key as well as the recipient.
   */
  @Deprecated(since = "2.20")
  public void signAndEncryptFile(
      String filename, String userID, String cryptedFilename, boolean asciiMode)
      throws HopException {
    signAndEncryptFile(filename, userID, null, cryptedFilename, asciiMode);
  }

  /**
   * Sign and encrypt a file
   *
   * @param filename file to encrypt
   * @param userID specific user id key, required: encrypting without one would let GnuPG fall back
   *     to the default recipient in gpg.conf
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param cryptedFilename crypted filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void signAndEncryptFile(
      String filename, String userID, String localUser, String cryptedFilename, boolean asciiMode)
      throws HopException {
    signAndEncryptFile(filename, userID, localUser, null, cryptedFilename, asciiMode);
  }

  /**
   * Sign and encrypt a file.
   *
   * @param passPhrase passphrase of the signing key, or empty when that key has none. It is written
   *     to GnuPG's standard input, never placed on the command line.
   */
  public void signAndEncryptFile(
      String filename,
      String userID,
      String localUser,
      String passPhrase,
      String cryptedFilename,
      boolean asciiMode)
      throws HopException {

    try {
      List<String> args = new ArrayList<>(BATCH_YES);
      if (asciiMode) {
        args.add("-a");
      }
      addRecipient(args, userID);
      addLocalUser(args, localUser);
      boolean withPassPhrase = !Utils.isEmpty(passPhrase);
      if (withPassPhrase) {
        addPassPhraseFromStdin(args);
      }
      args.add(CONST_OUTPUT);
      args.add(cryptedFilename);
      args.add(CONST_ENCRYPT);
      args.add(CONST_SIGN);
      args.add(END_OF_OPTIONS);
      args.add(filename);

      execGnuPG(args, withPassPhrase ? passPhrase : null, true);
    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * Sign a file.
   *
   * <p>The user ID is the key that signs. Signing has no recipient, so the value is passed as
   * {@code -u}: until Hop 2.20 it was passed as {@code -r}, which GnuPG accepts and ignores for
   * anything but encryption, so the key named here had no effect at all.
   *
   * @param filename file to sign
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param signedFilename signed filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void signFile(String filename, String localUser, String signedFilename, boolean asciiMode)
      throws HopException {
    signFile(filename, localUser, null, signedFilename, asciiMode);
  }

  /**
   * Sign a file.
   *
   * @param passPhrase passphrase of the signing key, or empty when that key has none. It is written
   *     to GnuPG's standard input, never placed on the command line.
   */
  public void signFile(
      String filename,
      String localUser,
      String passPhrase,
      String signedFilename,
      boolean asciiMode)
      throws HopException {
    try {
      List<String> args = new ArrayList<>(BATCH_YES);
      if (asciiMode) {
        args.add("-a");
      }
      addLocalUser(args, localUser);
      boolean withPassPhrase = !Utils.isEmpty(passPhrase);
      if (withPassPhrase) {
        addPassPhraseFromStdin(args);
      }
      args.add(CONST_OUTPUT);
      args.add(signedFilename);
      args.add(asciiMode ? "--clearsign" : CONST_SIGN);
      args.add(END_OF_OPTIONS);
      args.add(filename);

      execGnuPG(args, withPassPhrase ? passPhrase : null, true);

    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * Sign a file
   *
   * @param file file to sign
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param signedFile signed filename
   * @param asciiMode output ASCII file
   * @throws HopException
   */
  public void signFile(FileObject file, String localUser, FileObject signedFile, boolean asciiMode)
      throws HopException {
    signFile(file, localUser, null, signedFile, asciiMode);
  }

  /**
   * Sign a file.
   *
   * @param passPhrase passphrase of the signing key, or empty when that key has none. It is written
   *     to GnuPG's standard input, never placed on the command line.
   */
  public void signFile(
      FileObject file,
      String localUser,
      String passPhrase,
      FileObject signedFile,
      boolean asciiMode)
      throws HopException {
    try {
      signFile(
          HopVfs.getFilename(file),
          localUser,
          passPhrase,
          HopVfs.getFilename(signedFile),
          asciiMode);

    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * Verify a signature
   *
   * @param filename filename
   * @throws HopException
   */
  public void verifySignature(FileObject filename) throws HopException {
    verifySignature(HopVfs.getFilename(filename));
  }

  /**
   * Verify a signature
   *
   * @param filename filename
   * @throws HopException
   */
  public void verifySignature(String filename) throws HopException {

    execGnuPG(List.of(CONST_BATCH, "--verify", END_OF_OPTIONS, filename), null, true);
  }

  /**
   * Verify a signature for detached file
   *
   * @param signatureFilename filename
   * @param originalFilename this value in case of detached signature
   * @throws HopException
   */
  public void verifyDetachedSignature(String signatureFilename, String originalFilename)
      throws HopException {
    execGnuPG(
        List.of(CONST_BATCH, "--verify", END_OF_OPTIONS, signatureFilename, originalFilename),
        null,
        true);
  }

  /**
   * Verify a signature for detached file
   *
   * @param signatureFile filename
   * @param originalFile fill this value in case of detached signature
   * @throws HopException
   */
  public void verifyDetachedSignature(FileObject signatureFile, FileObject originalFile)
      throws HopException {
    verifyDetachedSignature(HopVfs.getFilename(signatureFile), HopVfs.getFilename(originalFile));
  }

  /**
   * Encrypt a string
   *
   * @param plainText input string to encrypt
   * @param keyID key ID of the key in GnuPG's key database to encrypt with, required: encrypting
   *     without one would let GnuPG fall back to the default recipient in gpg.conf
   * @return encrypted string
   * @throws HopException
   */
  public String encrypt(String plainText, String keyID) throws HopException {
    List<String> args = new ArrayList<>();
    addRecipient(args, keyID);
    args.add(CONST_ENCRYPT);

    return execGnuPG(args, plainText, false);
  }

  /**
   * Signs and encrypts a string, letting GnuPG choose the signing key.
   *
   * @deprecated use {@link #signAndEncrypt(String, String, String, String)}, which names the
   *     signing key as well as the recipient.
   */
  @Deprecated(since = "2.20")
  public String signAndEncrypt(String plainText, String userID, String passPhrase)
      throws HopException {
    return signAndEncrypt(plainText, userID, null, passPhrase);
  }

  /**
   * Signs and encrypts a string
   *
   * @param plainText input string to encrypt
   * @param userID key ID of the key in GnuPG's key database to encrypt with, required: encrypting
   *     without one would let GnuPG fall back to the default recipient in gpg.conf
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param passPhrase passphrase for the personal private key to sign with
   * @return encrypted string
   * @throws HopException
   */
  public String signAndEncrypt(String plainText, String userID, String localUser, String passPhrase)
      throws HopException {
    try {
      createTempFile(plainText);

      List<String> args = new ArrayList<>();
      addRecipient(args, userID);
      addLocalUser(args, localUser);
      addPassPhraseFromStdin(args);
      args.add("-se");
      args.add(END_OF_OPTIONS);
      args.add(getTempFileName());

      return execGnuPG(args, passPhrase, false);
    } finally {

      deleteTempFile();
    }
  }

  /**
   * Signs a string, letting GnuPG choose the signing key.
   *
   * @deprecated use {@link #sign(String, String, String)}, which names the signing key.
   */
  @Deprecated(since = "2.20")
  public String sign(String stringToSign, String passPhrase) throws HopException {
    return sign(stringToSign, null, passPhrase);
  }

  /**
   * Sign
   *
   * @param stringToSign input string to sign
   * @param localUser the key to sign with, optional: without one GnuPG signs with the default key
   *     from gpg.conf
   * @param passPhrase passphrase for the personal private key to sign with
   * @throws HopException
   */
  public String sign(String stringToSign, String localUser, String passPhrase) throws HopException {
    String retval;
    try {

      createTempFile(stringToSign);

      retval = execGnuPG(signArgs(getTempFileName(), localUser), passPhrase, false);

    } finally {
      deleteTempFile();
    }
    return retval;
  }

  /**
   * Decrypt a string
   *
   * @param cryptedText input string to decrypt
   * @param passPhrase passphrase for the personal private key to sign with
   * @return plain text
   * @throws HopException
   */
  public String decrypt(String cryptedText, String passPhrase) throws HopException {
    try {
      createTempFile(cryptedText);

      return execGnuPG(decryptArgs(getTempFileName()), passPhrase, false);

    } finally {
      deleteTempFile();
    }
  }

  /**
   * Create a unique temporary file when needed by one of the main methods. The file handle is store
   * in tmpFile object var.
   *
   * @param content data to write into the file
   * @throws HopException
   */
  // Safe: Files.createTempFile creates an owner-only (0600) file on POSIX systems: it can hold the
  // plain text to encrypt or sign and must not be readable by other OS users
  @SuppressWarnings("java:S5443")
  private void createTempFile(String content) throws HopException {
    this.tmpFile = null;

    try {
      this.tmpFile = Files.createTempFile("GnuPG", null).toFile();
      if (log.isDebug()) {
        log.logDebug(BaseMessages.getString(PKG, "GPG.TempFileCreated", getTempFileName()));
      }
    } catch (Exception e) {
      throw new HopException(BaseMessages.getString(PKG, "GPG.ErrorCreatingTempFile"), e);
    }

    try (FileWriter fw = new FileWriter(this.tmpFile)) {
      fw.write(content);
      fw.flush();
    } catch (Exception e) {
      // delete our file:
      deleteTempFile();

      throw new HopException(BaseMessages.getString(PKG, "GPG.ErrorWritingTempFile"), e);
    }
  }

  /**
   * Delete temporary file.
   *
   * @throws HopException
   */
  private void deleteTempFile() {
    if (this.tmpFile != null) {
      if (log.isDebug()) {
        log.logDebug(BaseMessages.getString(PKG, "GPG.DeletingTempFile", getTempFileName()));
      }
      if (!this.tmpFile.delete() && this.tmpFile.exists()) {
        log.logError("Unable to delete temporary file " + getTempFileName());
      }
    }
  }

  /**
   * Returns temporary filename.
   *
   * @return temporary filename
   */
  @SuppressWarnings("javabugs:S2259") // only called once createTempFile() has set tmpFile
  private String getTempFileName() {
    return this.tmpFile.getAbsolutePath();
  }

  public String toString() {
    return "GPG";
  }
}
