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

package org.apache.hop.ai.advisors.workflow;

import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.ai.engine.AiProposalParamSupport;
import org.apache.hop.ai.engine.AiProposalTypes;
import org.apache.hop.ai.engine.AiProposalXmlSupport;
import org.apache.hop.ai.engine.AiTransformConfigSupport;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.edit.WorkflowEdit;

/** Turns AI workflow proposals into the engine's {@link WorkflowEdit}s. */
final class WorkflowAiProposalEdits {
  private static final Class<?> PKG = WorkflowAiProposalEdits.class;

  static final String ACTION_PLUGIN_ID = "actionPluginId";
  static final String NAME = "name";
  static final String ACTION_NAME = "actionName";
  static final String NEW_NAME = "newName";
  static final String FROM_ACTION = "fromAction";
  static final String TO_ACTION = "toAction";
  static final String UNCONDITIONAL = "unconditional";
  static final String EVALUATION = "evaluation";
  static final String TEXT = "text";

  private WorkflowAiProposalEdits() {}

  /**
   * The edit a proposal asks for, or null for a proposal that does not change the workflow (a
   * clipboard or metadata proposal, which the workbench handles).
   */
  static WorkflowEdit toEdit(AiProposal proposal, WorkflowMeta workflowMeta) throws HopException {
    AiProposalTypes type = AiProposalTypes.of(proposal);
    if (type == null || type.isWorkbenchOwned()) {
      return null;
    }
    AiProposalParamSupport.Location location = AiProposalParamSupport.parseLocation(proposal);
    return switch (type) {
      case ADD_ACTION ->
          new WorkflowEdit.AddAction(
              proposal.parameter(NAME),
              proposal.parameter(ACTION_PLUGIN_ID),
              location.x(),
              location.y(),
              AiTransformConfigSupport.properties(proposal));
      case DELETE_ACTION -> new WorkflowEdit.DeleteAction(proposal.parameter(ACTION_NAME));
      case RENAME_ACTION ->
          new WorkflowEdit.RenameAction(
              proposal.parameter(ACTION_NAME), proposal.parameter(NEW_NAME));
      case CONFIGURE_ACTION ->
          new WorkflowEdit.ConfigureAction(
              proposal.parameter(ACTION_NAME),
              AiTransformConfigSupport.properties(
                  proposal, actionClass(workflowMeta, proposal.parameter(ACTION_NAME))));
      case REPLACE_ACTION ->
          new WorkflowEdit.ReplaceAction(
              proposal.parameter(ACTION_NAME),
              AiProposalXmlSupport.firstActionXml(AiProposalXmlSupport.requireXml(proposal)));
      case SET_ACTION_LOCATION ->
          new WorkflowEdit.SetActionLocation(
              proposal.parameter(ACTION_NAME), location.x(), location.y());
      // A hop is unconditional only when the proposal says so, also from Start.
      case ADD_WORKFLOW_HOP ->
          new WorkflowEdit.AddHop(
              proposal.parameter(FROM_ACTION),
              proposal.parameter(TO_ACTION),
              true,
              AiProposalParamSupport.parseEvaluation(proposal.parameter(EVALUATION)),
              AiProposalParamSupport.parseUnconditional(proposal.parameter(UNCONDITIONAL)));
      case DELETE_WORKFLOW_HOP ->
          new WorkflowEdit.DeleteHop(
              proposal.parameter(FROM_ACTION), proposal.parameter(TO_ACTION));
      case ADD_WORKFLOW_NOTE ->
          new WorkflowEdit.AddNote(
              proposal.parameter(TEXT),
              location.x(),
              location.y(),
              optionalSize(proposal.parameter("width")),
              optionalSize(proposal.parameter("height")));
      default ->
          throw new HopException(
              BaseMessages.getString(PKG, "WorkflowAiProposalApplier.UnsupportedType", type));
    };
  }

  /** A note width or height; null keeps the note's default, as a value that is not a number. */
  private static Integer optionalSize(String value) {
    int size = AiProposalParamSupport.parseOptionalSize(value, Integer.MIN_VALUE);
    return size == Integer.MIN_VALUE ? null : size;
  }

  /** The metadata class of an existing action, so its aliases resolve against its real schema. */
  private static Class<?> actionClass(WorkflowMeta workflowMeta, String name) {
    if (workflowMeta == null || Utils.isEmpty(name)) {
      return null;
    }
    ActionMeta action = workflowMeta.findAction(name);
    if (action == null || action.getAction() == null) {
      return null;
    }
    return action.getAction().getClass();
  }
}
