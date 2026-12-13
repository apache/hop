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

package org.apache.hop.git;

import org.apache.hop.git.model.UIGit;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.MessageBox;
import org.eclipse.swt.widgets.Shell;

/**
 * Branch operations offered both by the git menu of the file explorer and by the git perspective,
 * so that they ask the same questions and protect the same work wherever they are started.
 */
public class GitBranchActions {

  private static final Class<?> PKG = GitGuiPlugin.class;

  private GitBranchActions() {
    // Utility class
  }

  /**
   * Delete a local branch after asking for confirmation. A branch with commits which are neither in
   * the current branch nor in the remote branch it tracks gets a warning that those commits are
   * lost, the way {@code git branch -d} refuses to delete it without {@code -D}.
   *
   * @param shell the parent of the dialogs
   * @param git the repository
   * @param name the short name of the local branch
   * @return true if the branch was deleted. The status bar then says so.
   */
  public static boolean deleteLocalBranch(Shell shell, UIGit git, String name) {
    // The current branch can't be deleted
    //
    if (name == null || name.equals(git.getBranch())) {
      return false;
    }

    boolean merged;
    try {
      merged = git.isBranchMerged(name);
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchError.Message", name),
          e);
      return false;
    }

    MessageBox confirmation =
        new MessageBox(shell, (merged ? SWT.ICON_QUESTION : SWT.ICON_WARNING) | SWT.YES | SWT.NO);
    if (merged) {
      confirmation.setText(
          BaseMessages.getString(
              PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchConfirmation.Header"));
      confirmation.setMessage(
          BaseMessages.getString(
              PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchConfirmation.Message", name));
    } else {
      confirmation.setText(
          BaseMessages.getString(
              PKG, "GitGuiPlugin.Dialog.Branch.DeleteUnmergedBranchConfirmation.Header"));
      confirmation.setMessage(
          BaseMessages.getString(
              PKG,
              "GitGuiPlugin.Dialog.Branch.DeleteUnmergedBranchConfirmation.Message",
              name,
              git.getBranch()));
    }
    if (confirmation.open() != SWT.YES) {
      return false;
    }

    // Confirmed, also for a branch which isn't merged: the check above is the one git does
    //
    if (!git.deleteBranch(name, true)) {
      return false;
    }
    GitGuiPlugin.getInstance()
        .showStatusMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Status.BranchDeleted", name));
    return true;
  }
}
