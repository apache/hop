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

package org.apache.hop.ui.hopgui.file.shared;

import java.io.IOException;
import java.io.InputStream;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Shell;

/**
 * Remembers a file as its tab last read or wrote it, so that saving the tab doesn't silently undo
 * what something else wrote since: another Hop GUI, a {@code git pull}, an AI agent.
 */
public final class FileChangeGuard {

  private static final Class<?> PKG = FileChangeGuard.class;

  private String hash;

  /**
   * What it remembers, for a tab that is opened again with what it had.
   *
   * @return the hash of the file, empty when it didn't exist, or null when there is no telling
   */
  public String getHash() {
    return hash;
  }

  public void setHash(String hash) {
    this.hash = hash;
  }

  /**
   * Remember the file as it is now: its tab has just read or written it.
   *
   * @param filename the file of the tab, or null when it has none yet
   */
  public void remember(String filename, IVariables variables) {
    hash = null;
    if (Utils.isEmpty(filename)) {
      return;
    }
    try {
      hash = hashOf(filename, variables);
    } catch (Exception e) {
      LogChannel.UI.logDebug("Unable to tell later whether '" + filename + "' changed: " + e);
    }
  }

  /** Whether something else changed the file since it was remembered. A deleted file hasn't. */
  public boolean isChanged(String filename, IVariables variables) {
    if (hash == null || Utils.isEmpty(filename)) {
      return false;
    }
    try {
      String now = hashOf(filename, variables);
      return !now.isEmpty() && !now.equals(hash);
    } catch (Exception e) {
      LogChannel.UI.logDebug("Unable to tell whether '" + filename + "' changed: " + e);
      return false;
    }
  }

  /**
   * Ask whether to save when that replaces what something else wrote.
   *
   * @return true to save
   */
  public boolean confirmSave(Shell shell, String filename, IVariables variables) {
    if (shell == null || shell.isDisposed() || !isChanged(filename, variables)) {
      return true;
    }
    MessageBox box = new MessageBox(shell, SWT.YES | SWT.NO | SWT.ICON_WARNING);
    box.setText(BaseMessages.getString(PKG, "FileChangeGuard.Dialog.Title"));
    box.setMessage(BaseMessages.getString(PKG, "FileChangeGuard.Dialog.Message", filename));
    box.setNoByDefault(true);
    return (box.open() & SWT.YES) != 0;
  }

  /** The hash of what is in the file now, empty when it doesn't exist. */
  private static String hashOf(String filename, IVariables variables)
      throws HopFileException, IOException {
    FileObject file = HopVfs.getFileObject(filename, variables);
    // VFS remembers what it knew of the file
    file.refresh();
    if (!file.exists()) {
      return "";
    }
    try (InputStream stream = HopVfs.getInputStream(file)) {
      return DigestUtils.sha256Hex(stream);
    }
  }
}
