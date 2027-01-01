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

package org.apache.hop.ui.core.dialog;

import java.lang.reflect.InvocationTargetException;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Getter;
import org.apache.hop.core.Const;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.IRunnableWithProgress;
import org.apache.hop.core.ProgressNullMonitorListener;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.WindowProperty;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.SWTException;
import org.eclipse.swt.graphics.Cursor;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.ProgressBar;
import org.eclipse.swt.widgets.Shell;

/** A modal dialog that displays progress during a long running operation. */
public class ProgressMonitorDialog {
  private static final Class<?> PKG = ProgressMonitorDialog.class;

  protected Shell parent;
  protected Shell shell;
  private Display display;

  @Getter protected IProgressMonitor progressMonitor;

  private Label wlTask;
  private Label wlSubTask;
  private ProgressBar wProgressBar;
  private boolean isCancelled;
  private volatile InvocationTargetException targetException;
  private volatile InterruptedException interruptedException;
  private volatile boolean workEnded;

  public ProgressMonitorDialog(Shell parent) {
    this.parent = parent;
    this.progressMonitor = new ProgressMonitor();
  }

  public void run(boolean cancelable, IRunnableWithProgress runnable)
      throws InvocationTargetException, InterruptedException {
    if (EnvironmentUtils.getInstance().isWeb()) {
      runnable.run(new ProgressNullMonitorListener());
      return;
    }

    createModalShell(cancelable);
    int margin = layoutProgressWidgets();
    addCancelButtonIfNeeded(cancelable, margin);
    BaseTransformDialog.setSize(shell);
    addShellCloseHandler();
    shell.open();

    Cursor oldCursor = shell.getCursor();
    parent.setCursor(display.getSystemCursor(SWT.CURSOR_WAIT));
    try {
      scheduleBackgroundWork(runnable);
      pumpDisplayUntilShellDisposed();
    } finally {
      parent.setCursor(oldCursor);
    }
  }

  private void createModalShell(boolean cancelable) {
    shell =
        new Shell(parent, SWT.RESIZE | SWT.APPLICATION_MODAL | (cancelable ? SWT.CLOSE : SWT.NONE));
    shell.setText(BaseMessages.getString(PKG, "ProgressMonitorDialog.Shell.Title"));
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    PropsUi.setLook(shell);
    display = shell.getDisplay();

    FormLayout formLayout = new FormLayout();
    formLayout.marginTop = PropsUi.getFormMargin();
    formLayout.marginLeft = PropsUi.getFormMargin();
    formLayout.marginRight = PropsUi.getFormMargin();
    formLayout.marginBottom = PropsUi.getFormMargin();
    shell.setLayout(formLayout);
  }

  private int layoutProgressWidgets() {
    int margin = PropsUi.getMargin();

    Label wlImage = new Label(shell, SWT.NONE);
    wlImage.setImage(GuiResource.getInstance().getImageHopUi());
    PropsUi.setLook(wlImage);
    FormData fdlImage = new FormData();
    fdlImage.right = new FormAttachment(100, 0);
    fdlImage.top = new FormAttachment(0, 0);
    wlImage.setLayoutData(fdlImage);

    wlTask = new Label(shell, SWT.LEFT);
    wlTask.setText(BaseMessages.getString(PKG, "ProgressMonitorDialog.InitialTaskLabel"));
    PropsUi.setLook(wlTask);
    FormData fdlTask = new FormData();
    fdlTask.left = new FormAttachment(0, 0);
    fdlTask.top = new FormAttachment(0, 0);
    fdlTask.right = new FormAttachment(wlImage, -margin);
    wlTask.setLayoutData(fdlTask);

    wlSubTask = new Label(shell, SWT.LEFT);
    wlSubTask.setText(BaseMessages.getString(PKG, "ProgressMonitorDialog.InitialSubTaskLabel"));
    PropsUi.setLook(wlSubTask);
    FormData fdlSubTask = new FormData();
    fdlSubTask.left = new FormAttachment(0, 0);
    fdlSubTask.top = new FormAttachment(wlTask, margin);
    fdlSubTask.right = new FormAttachment(wlImage, -margin);
    wlSubTask.setLayoutData(fdlSubTask);

    wProgressBar = new ProgressBar(shell, SWT.HORIZONTAL);
    wProgressBar.setMinimum(0);
    wProgressBar.setMaximum(100);
    wProgressBar.setSelection(0);
    FormData fdProgressBar = new FormData();
    fdProgressBar.left = new FormAttachment(0, 0);
    fdProgressBar.right = new FormAttachment(wlImage, -margin);
    fdProgressBar.top = new FormAttachment(wlSubTask, margin);
    wProgressBar.setLayoutData(fdProgressBar);

    return margin;
  }

  private void addCancelButtonIfNeeded(boolean cancelable, int margin) {
    if (!cancelable) {
      return;
    }
    Button wCancel = new Button(shell, SWT.PUSH);
    wCancel.setText(BaseMessages.getString("System.Button.Cancel"));
    wCancel.addListener(
        SWT.Selection,
        e -> {
          isCancelled = true;
          if (display != null && !display.isDisposed()) {
            display.wake();
          }
        });
    BaseTransformDialog.positionBottomButtons(shell, new Button[] {wCancel}, margin, wProgressBar);
  }

  private void addShellCloseHandler() {
    shell.addListener(
        SWT.Close,
        e -> {
          e.doit = false;
          isCancelled = true;
          if (display != null && !display.isDisposed()) {
            display.wake();
          }
        });
  }

  private void scheduleBackgroundWork(IRunnableWithProgress runnable) {
    Runnable launch =
        () -> new Thread(() -> runMonitoredWork(runnable), "Hop-ProgressMonitor-Worker").start();
    display.asyncExec(launch);
  }

  void runMonitoredWork(IRunnableWithProgress runnable) {
    try {
      runnable.run(progressMonitor);
    } catch (InvocationTargetException e) {
      targetException = e;
    } catch (InterruptedException e) {
      interruptedException = e;
      Thread.currentThread().interrupt();
    } catch (RuntimeException | Error e) {
      // Else the worker thread ends silently and run() returns as if the work had succeeded.
      targetException = new InvocationTargetException(e);
    } finally {
      // Callers that forget monitor.done() must not leave the modal dialog up forever.
      // dispose() is idempotent, so callers that do call done() are unaffected.
      dispose();
      workEnded = true;
      // The event loop may sleep on a shell that done() disposed already. A message, not only a
      // wake(): on GTK a wake() that comes before the loop sleeps can be lost, and the loop would
      // sleep on; sleep() returns at once while a message is pending.
      if (display != null && !display.isDisposed()) {
        try {
          display.asyncExec(() -> {});
        } catch (SWTException e) {
          // The display is disposed meanwhile: there is no event loop to end
        }
      }
    }
  }

  private void pumpDisplayUntilShellDisposed()
      throws InvocationTargetException, InterruptedException {
    while (!shell.isDisposed()) {
      if (interruptedException != null || targetException != null) {
        dispose();
        throwFailure();
      }
      dispatchOrSleep();
    }
    // A work that calls monitor.done() closes the shell before it ends: its failure is only known
    // once it has ended. The events are still dispatched, for a work that calls syncExec.
    while (!workEnded && !display.isDisposed()) {
      dispatchOrSleep();
    }
    throwFailure();
  }

  private void dispatchOrSleep() {
    if (!display.readAndDispatch()) {
      display.sleep();
    }
  }

  /** Throws what the work ended with, if it did not end normally. */
  void throwFailure() throws InvocationTargetException, InterruptedException {
    if (interruptedException != null) {
      throw interruptedException;
    }
    if (targetException != null) {
      throw targetException;
    }
  }

  public Shell getShell() {
    return shell;
  }

  private void dispose() {
    if (display == null || display.isDisposed()) {
      return;
    }

    Runnable disposeRunnable =
        () -> {
          if (shell == null || shell.isDisposed()) {
            return;
          }
          try {
            PropsUi.getInstance().setScreen(new WindowProperty(shell));
          } catch (Exception e) {
            // Ignore race condition when shell is already being torn down.
          }
          if (!shell.isDisposed()) {
            shell.dispose();
          }
        };

    if (Display.getCurrent() == display) {
      disposeRunnable.run();
    } else {
      display.syncExec(disposeRunnable);
    }
  }

  /**
   * SWT builds a {@code char[length * 2]} copy of a label to escape mnemonics. A progress line is
   * one row, and an unbounded string here is what ran the GUI out of heap while deleting.
   */
  static final int MAX_LABEL_CHARS = 2000;

  static String labelText(String message) {
    String text = Const.NVL(message, "");
    if (text.length() <= MAX_LABEL_CHARS) {
      return text;
    }
    return text.substring(0, MAX_LABEL_CHARS);
  }

  private class ProgressMonitor implements IProgressMonitor {

    /** IProgressMonitor.worked() reports deltas; we accumulate for the SWT progress bar. */
    private int workedAccumulated;

    private final AtomicBoolean workedFlushScheduled = new AtomicBoolean(false);

    /** Only the latest sub-task is queued. One event per execution exhausts the heap. */
    private volatile String pendingSubTask;

    private final AtomicBoolean subTaskFlushScheduled = new AtomicBoolean(false);

    private volatile String pendingTaskName;

    private final AtomicBoolean taskNameFlushScheduled = new AtomicBoolean(false);

    private final Runnable workedFlushRunnable =
        () -> {
          workedFlushScheduled.set(false);
          synchronized (shell) {
            if (shell.isDisposed() || wlTask.isDisposed()) {
              return;
            }
            try {
              int max = wProgressBar.getMaximum();
              int selection = Math.min(workedAccumulated, max > 0 ? max : workedAccumulated);
              wProgressBar.setSelection(selection);
            } catch (Exception e) {
              // Ignore race condition
            }
          }
        };

    @Override
    public void beginTask(String message, int nrWorks) {
      workedAccumulated = 0;
      display.asyncExec(
          () -> {
            synchronized (shell) {
              if (shell.isDisposed() || wlTask.isDisposed()) {
                return;
              }
              try {
                wlTask.setText(labelText(message));
                wProgressBar.setMaximum(nrWorks);
                wProgressBar.setSelection(0);
              } catch (Exception e) {
                // Ignore race condition
              }
            }
          });
    }

    private final Runnable subTaskFlushRunnable =
        () -> {
          subTaskFlushScheduled.set(false);
          String message = pendingSubTask;
          synchronized (shell) {
            if (shell.isDisposed() || wlSubTask.isDisposed()) {
              return;
            }
            try {
              wlSubTask.setText(labelText(message));
            } catch (Exception e) {
              // Ignore race condition
            }
          }
        };

    @Override
    public void subTask(String message) {
      pendingSubTask = message;
      if (display == null || display.isDisposed()) {
        return;
      }
      if (subTaskFlushScheduled.compareAndSet(false, true)) {
        display.asyncExec(subTaskFlushRunnable);
      }
    }

    @Override
    public boolean isCanceled() {
      return isCancelled;
    }

    @Override
    public void worked(int nrWorks) {
      if (nrWorks <= 0) {
        return;
      }
      workedAccumulated += nrWorks;
      if (workedFlushScheduled.compareAndSet(false, true)) {
        display.asyncExec(workedFlushRunnable);
      }
    }

    @Override
    public void done() {
      workedAccumulated = 0;
      workedFlushScheduled.set(false);
      dispose();
    }

    private final Runnable taskNameFlushRunnable =
        () -> {
          taskNameFlushScheduled.set(false);
          String taskName = pendingTaskName;
          synchronized (shell) {
            if (shell.isDisposed() || wlTask.isDisposed()) {
              return;
            }
            try {
              wlTask.setText(labelText(taskName));
            } catch (Exception e) {
              // Ignore race condition
            }
          }
        };

    @Override
    public void setTaskName(String taskName) {
      pendingTaskName = taskName;
      if (display == null || display.isDisposed()) {
        return;
      }
      if (taskNameFlushScheduled.compareAndSet(false, true)) {
        display.asyncExec(taskNameFlushRunnable);
      }
    }
  }
}
