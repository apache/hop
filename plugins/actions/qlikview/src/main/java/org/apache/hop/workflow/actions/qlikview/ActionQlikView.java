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

package org.apache.hop.workflow.actions.qlikview;

import java.util.Objects;
import java.util.function.BooleanSupplier;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

/**
 * Starts a task of the QlikView Distribution Service with Event Driven Execution (EDX), through the
 * QlikView Management Service API (see {@link QmsClient}), as {@code QMSEDX.exe} does: the reload
 * of a document, for instance. The task must have an EDX trigger, with its password if any. By
 * default the action waits for the end of the task, and fails when it fails.
 *
 * <p>The QMS, its distribution service and the account are those of a {@link QlikViewConnection}:
 * the QMS is called with its Windows user and password, which must be a member of the {@code
 * QlikView EDX} or {@code QlikView Administrators} group of the QMS host.
 *
 * <p>The log level of the workflow tells what is logged: Basic the start and the end of the task,
 * Detailed each status of the task, Debug the answers of the QMS.
 */
@Action(
    id = ActionQlikView.ID,
    image = "qlikview.svg",
    name = "i18n::ActionQlikView.Name",
    description = "i18n::ActionQlikView.Description",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Utility",
    keywords = "i18n::ActionQlikView.Keywords",
    documentationUrl = "/workflow/actions/qlikview.html")
@GuiPlugin
@Getter
@Setter
public class ActionQlikView extends ActionBase implements IAction {

  private static final Class<?> PKG = ActionQlikView.class;

  /** The plugin id, stored in the workflows. */
  public static final String ID = "QLIKVIEW";

  /** How often the status of a running task is read. */
  private static final long POLLING_MILLIS = 5_000;

  /** The parent of the widgets of the dialog, built from the annotated fields. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "ActionQlikView.Dialog.Options";

  /** The name of the {@link QlikViewConnection}: the QMS and its distribution service. */
  @GuiWidgetElement(
      id = "connection",
      order = "0100",
      type = GuiElementType.METADATA,
      metadata = QlikViewConnection.class,
      label = "i18n::ActionQlikView.Connection.Label",
      toolTip = "i18n::ActionQlikView.Connection.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "connection")
  private String connection;

  /** The name or the id of the task of the Distribution Service, may hold variables. */
  @GuiWidgetElement(
      id = "taskName",
      order = "0200",
      type = GuiElementType.TEXT,
      label = "i18n::ActionQlikView.TaskName.Label",
      toolTip = "i18n::ActionQlikView.TaskName.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "task_name")
  private String taskName;

  /** The password of the EDX trigger of the task, may hold variables, stored encrypted. */
  @GuiWidgetElement(
      id = "edxPassword",
      order = "0300",
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::ActionQlikView.EdxPassword.Label",
      toolTip = "i18n::ActionQlikView.EdxPassword.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "edx_password", password = true)
  private String edxPassword;

  /** True to wait for the end of the task, false to succeed once it is started. */
  @GuiWidgetElement(
      id = "waitForEnd",
      order = "0400",
      type = GuiElementType.CHECKBOX,
      label = "i18n::ActionQlikView.WaitForEnd.Label",
      toolTip = "i18n::ActionQlikView.WaitForEnd.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "wait_for_end")
  private boolean waitForEnd = true;

  /** Creates the action, waiting for the end of the task. */
  public ActionQlikView() {
    this("");
  }

  /**
   * Creates the action, waiting for the end of the task.
   *
   * @param name the name of the action
   */
  public ActionQlikView(String name) {
    super(name, "");
  }

  /** {@inheritDoc} */
  @Override
  public ActionQlikView clone() {
    return (ActionQlikView) super.clone();
  }

  /** {@inheritDoc} The action succeeds or fails, so that success and failure hops are followed. */
  @Override
  public boolean isEvaluation() {
    return true;
  }

  /** {@inheritDoc} A hop drawn from the action is a success hop, skipped when the task fails. */
  @Override
  public boolean isUnconditional() {
    return false;
  }

  /**
   * {@inheritDoc} Starts the task, then waits for its end when asked: fails when the task isn't
   * started, fails, or the workflow is stopped meanwhile. The task keeps running on the
   * Distribution Service when the workflow is stopped.
   */
  @Override
  public Result execute(Result result, int nr) {
    result.setResult(false);
    String task = resolve(taskName);
    try {
      String connectionName = resolve(connection);
      if (StringUtils.isBlank(connectionName) || StringUtils.isBlank(task)) {
        throw new HopException(BaseMessages.getString(PKG, "ActionQlikView.Error.Missing"));
      }
      QlikViewConnection qlikView =
          getMetadataProvider().getSerializer(QlikViewConnection.class).load(connectionName);
      if (qlikView == null) {
        throw new HopException(
            BaseMessages.getString(PKG, "ActionQlikView.Error.Connection", connectionName));
      }
      QmsClient qms = qlikView.createClient(this, getLogChannel());
      String qds = StringUtils.trimToNull(resolve(qlikView.getQdsId()));
      if (qds == null) {
        qds = qms.findDistributionServiceId();
        // To set in the connection, so that the account needs the QlikView EDX group only
        logBasic(BaseMessages.getString(PKG, "ActionQlikView.Log.QdsId", qds, connectionName));
      } else if (!isGuid(qds)) {
        // The QMS can't parse it, with a message about its deserializer
        throw new HopException(BaseMessages.getString(PKG, "ActionQlikView.Error.QdsId", qds));
      }
      String executionId =
          qms.triggerEdxTask(
              qds, task, Encr.decryptPasswordOptionallyEncrypted(resolve(edxPassword)));
      logBasic(BaseMessages.getString(PKG, "ActionQlikView.Log.Started", task, executionId));
      boolean isSuccess =
          !waitForEnd
              || waitForEnd(
                  qms,
                  qds,
                  executionId,
                  task,
                  POLLING_MILLIS,
                  () -> parentWorkflow != null && parentWorkflow.isStopped(),
                  getLogChannel());
      result.setResult(isSuccess);
      if (!isSuccess) {
        result.setNrErrors(result.getNrErrors() + 1);
      }
    } catch (HopException e) {
      result.setNrErrors(result.getNrErrors() + 1);
      logError(BaseMessages.getString(PKG, "ActionQlikView.Error.Task", task), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      result.setNrErrors(result.getNrErrors() + 1);
    }
    return result;
  }

  /**
   * Tells if a text is a GUID, as the QMS identifies its services: {@code
   * 4ce9e5d9-0b8f-4c2a-9a4c-2f2d2a6c1e01}, braces allowed.
   *
   * @param text the text
   * @return true for a GUID
   */
  static boolean isGuid(String text) {
    return text.matches("\\{?\\p{XDigit}{8}(-\\p{XDigit}{4}){3}-\\p{XDigit}{12}}?");
  }

  /**
   * Waits for the end of an execution of an EDX task, logging each new status at the detailed
   * level.
   *
   * @param qms the QMS
   * @param qds the id of the distribution service
   * @param executionId the execution started
   * @param task the task, for the log
   * @param pollingMillis how often the status is read
   * @param isStopped tells when to stop waiting: the workflow is stopped
   * @param log the log channel
   * @return true when the task has completed, with or without warning; false when it failed or the
   *     wait was stopped
   * @throws HopException if the QMS fails
   * @throws InterruptedException if the thread is interrupted
   */
  static boolean waitForEnd(
      QmsClient qms,
      String qds,
      String executionId,
      String task,
      long pollingMillis,
      BooleanSupplier isStopped,
      ILogChannel log)
      throws HopException, InterruptedException {
    String lastStatus = null;
    while (true) {
      Thread.sleep(pollingMillis);
      if (isStopped.getAsBoolean()) {
        log.logError(BaseMessages.getString(PKG, "ActionQlikView.Error.Stopped", task));
        return false;
      }
      QmsClient.EdxStatus status = qms.getEdxTaskStatus(qds, executionId);
      if (!Objects.equals(status.taskStatus(), lastStatus)) {
        lastStatus = status.taskStatus();
        log.logDetailed(BaseMessages.getString(PKG, "ActionQlikView.Log.Status", task, lastStatus));
      }
      if (status.isFailed()) {
        log.logError(
            BaseMessages.getString(PKG, "ActionQlikView.Error.Failed", task, status.logFile()));
        return false;
      }
      if (status.isEnded()) {
        log.logBasic(
            BaseMessages.getString(
                PKG, "ActionQlikView.Log.Ended", task, status.taskStatus(), status.logFile()));
        return true;
      }
    }
  }
}
