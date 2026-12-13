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

package org.apache.hop.git.util;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.git.GitGuiPlugin;
import org.apache.hop.git.model.UIGit;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.hopgui.delegates.HopGuiFileBeforeCommitExtension;
import org.eclipse.jgit.lib.RepositoryState;

/**
 * Commits a selection of files the same way wherever Hop GUI offers a commit: the git commit
 * perspective, and the commit dialog of the file explorer which takes over when that perspective is
 * not available.
 *
 * <ol>
 *   <li>A merge, cherry-pick or revert in progress is committed as a whole. A selection which
 *       leaves staged files out is refused instead of quietly committing them anyway.
 *   <li>The pre-commit listeners run before anything is staged, so a refusal leaves the index as it
 *       was.
 *   <li>Only the selected paths go into the commit. Other staged files are taken out of the index;
 *       their changes stay in the working tree.
 * </ol>
 */
public class GitCommitter {

  private static final Class<?> PKG = GitGuiPlugin.class;

  /** What became of a commit. */
  public enum Outcome {
    /** The commit was made. */
    COMMITTED,
    /** Git is in the middle of an operation which has to be committed as a whole. */
    PARTIAL_COMMIT_DURING_OPERATION,
    /** A pre-commit listener refused the commit. Nothing was staged. */
    REFUSED
  }

  /**
   * The outcome of a commit.
   *
   * @param outcome what happened
   * @param detail the name of the operation in progress, or the reason a listener gave for refusing
   *     the commit (may be null); null when the commit was made
   */
  public record Result(Outcome outcome, String detail) {
    public boolean isCommitted() {
      return outcome == Outcome.COMMITTED;
    }
  }

  private GitCommitter() {
    // Utility class
  }

  /**
   * Commit the given paths.
   *
   * @param git the repository
   * @param log the log channel for the pre-commit listeners
   * @param variables the variables for the pre-commit listeners
   * @param paths the paths to commit, relative to the work tree
   * @param authorName the author, as "name &lt;email&gt;"
   * @param message the commit message
   * @param amend whether to amend the last commit
   * @return the outcome
   * @throws HopException if staging or the commit itself fails
   */
  public static Result commit(
      UIGit git,
      ILogChannel log,
      IVariables variables,
      List<String> paths,
      String authorName,
      String message,
      boolean amend)
      throws HopException {
    RepositoryState state = git.getRepositoryState();
    if (state != RepositoryState.SAFE && !git.getStagedPathsExcept(paths).isEmpty()) {
      return new Result(Outcome.PARTIAL_COMMIT_DURING_OPERATION, getOperationLabel(state));
    }

    HopGuiFileBeforeCommitExtension preCommit =
        PreCommitCheck.check(log, variables, git.getDirectory(), paths);
    if (preCommit.isCancelled()) {
      return new Result(Outcome.REFUSED, preCommit.getCancelReason());
    }

    git.commitPaths(paths, authorName, message, amend);
    return new Result(Outcome.COMMITTED, null);
  }

  /**
   * The name of the operation git is in the middle of, to name it in a message.
   *
   * @param state the state of the repository
   * @return the name of the operation, or null when git is not in the middle of one
   */
  public static String getOperationLabel(RepositoryState state) {
    return switch (state) {
      case SAFE -> null;
      case MERGING, MERGING_RESOLVED ->
          BaseMessages.getString(PKG, "GitCommitPerspective.Operation.Merge.Label");
      case CHERRY_PICKING, CHERRY_PICKING_RESOLVED ->
          BaseMessages.getString(PKG, "GitCommitPerspective.Operation.CherryPick.Label");
      case REVERTING, REVERTING_RESOLVED ->
          BaseMessages.getString(PKG, "GitCommitPerspective.Operation.Revert.Label");
      default -> state.getDescription();
    };
  }
}
