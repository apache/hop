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

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.ai.advisor.AiProposalValidation;
import org.apache.hop.ai.engine.AiMetadataProposalSupport;
import org.apache.hop.ai.engine.AiProposalParamSupport;
import org.apache.hop.ai.engine.AiProposalTypes;
import org.apache.hop.ai.engine.AiProposalXmlSupport;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;

/**
 * Validates AI workflow proposals against the open graph before the user applies them.
 *
 * <p>The proposal's own parameters are checked here: that the ones a type needs are there, and that
 * locations are numbers and flags Y or N. What the change does to the workflow (names that exist or
 * are taken, a replacement of another plugin) is checked by {@link WorkflowEditor}, the same as for
 * any other edit.
 */
public final class WorkflowAiProposalValidator {
  private static final String CONST_LOCATION_NOT_INTEGERS =
      "WorkflowAiProposalValidator.LocationNotIntegers";
  private static final String CONST_ACTION_NAME_REQUIRED =
      "WorkflowAiProposalValidator.ActionNameRequired";

  private static final Class<?> PKG = WorkflowAiProposalValidator.class;

  private WorkflowAiProposalValidator() {}

  public static List<AiProposalValidation> validate(
      WorkflowMeta workflowMeta, List<AiProposal> proposals) {
    return validate(workflowMeta, proposals, null);
  }

  public static List<AiProposalValidation> validate(
      WorkflowMeta workflowMeta,
      List<AiProposal> proposals,
      IHopMetadataProvider metadataProvider) {
    List<AiProposalValidation> results = new ArrayList<>();
    if (proposals == null) {
      return results;
    }
    // The proposals that pass the checks here become edits, which the editor checks as one batch:
    // an action added by one proposal exists for the next.
    List<WorkflowEdit> edits = new ArrayList<>();
    List<Integer> editProposals = new ArrayList<>();
    for (int i = 0; i < proposals.size(); i++) {
      AiProposal proposal = proposals.get(i);
      AiProposalValidation result = validateParameters(workflowMeta, proposal, metadataProvider);
      if (result == null) {
        try {
          edits.add(WorkflowAiProposalEdits.toEdit(proposal, workflowMeta));
          editProposals.add(i);
        } catch (Exception e) {
          result =
              blocked(
                  proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.InvalidXml"));
        }
      }
      results.add(result);
    }
    if (!edits.isEmpty()) {
      List<EditCheck> checks = WorkflowEditor.check(workflowMeta, edits, metadataProvider);
      for (int k = 0; k < checks.size(); k++) {
        int index = editProposals.get(k);
        results.set(index, fromCheck(proposals.get(index), checks.get(k)));
      }
    }
    return results;
  }

  /**
   * The result for a proposal that is decided here, or null when its parameters are complete and
   * the editor checks the change itself.
   */
  private static AiProposalValidation validateParameters(
      WorkflowMeta workflowMeta, AiProposal proposal, IHopMetadataProvider metadataProvider) {
    AiProposalTypes type = AiProposalTypes.of(proposal);
    if (type == null) {
      return blocked(
          proposal,
          Utils.isEmpty(proposal.getType())
              ? BaseMessages.getString(PKG, "WorkflowAiProposalValidator.NoType")
              : BaseMessages.getString(
                  PKG, "WorkflowAiProposalValidator.UnknownType", proposal.getType()));
    }
    if (!type.isWorkflowType()) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.NotOwnType", type));
    }
    if (workflowMeta == null) {
      return blocked(proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.NoGraph"));
    }
    return switch (type) {
      case ADD_ACTION -> validateAddAction(proposal);
      case DELETE_ACTION, CONFIGURE_ACTION -> requireActionName(proposal);
      case RENAME_ACTION -> validateRenameAction(proposal);
      case ADD_WORKFLOW_HOP -> validateAddWorkflowHop(proposal);
      case DELETE_WORKFLOW_HOP -> requireHopEnds(proposal);
      case SET_ACTION_LOCATION -> validateSetActionLocation(proposal);
      case ADD_WORKFLOW_NOTE -> validateAddWorkflowNote(proposal);
      case CLIPBOARD_ACTIONS -> validateClipboardActions(proposal);
      case REPLACE_ACTION -> validateReplaceAction(proposal);
      case CLIPBOARD_METADATA, SAVE_METADATA ->
          AiMetadataProposalSupport.validate(proposal, metadataProvider);
      default ->
          blocked(
              proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.UnsupportedType"));
    };
  }

  private static AiProposalValidation validateAddAction(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.ACTION_PLUGIN_ID))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.PluginIdRequired"));
    }
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.NAME))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.NameRequired"));
    }
    if (!AiProposalParamSupport.parseLocation(proposal).isValid()) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_LOCATION_NOT_INTEGERS));
    }
    return null;
  }

  private static AiProposalValidation requireActionName(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.ACTION_NAME))) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_ACTION_NAME_REQUIRED));
    }
    return null;
  }

  private static AiProposalValidation validateRenameAction(AiProposal proposal) {
    AiProposalValidation nameRequired = requireActionName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.NEW_NAME))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.NewNameRequired"));
    }
    return null;
  }

  private static AiProposalValidation requireHopEnds(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.FROM_ACTION))
        || Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.TO_ACTION))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.HopEndsRequired"));
    }
    return null;
  }

  private static AiProposalValidation validateAddWorkflowHop(AiProposal proposal) {
    AiProposalValidation endsRequired = requireHopEnds(proposal);
    if (endsRequired != null) {
      return endsRequired;
    }
    String unconditional = proposal.parameter(WorkflowAiProposalEdits.UNCONDITIONAL);
    if (!Utils.isEmpty(unconditional) && !AiProposalParamSupport.isYesNo(unconditional)) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.UnconditionalYesNo"));
    }
    String evaluation = proposal.parameter(WorkflowAiProposalEdits.EVALUATION);
    if (!Utils.isEmpty(evaluation) && !AiProposalParamSupport.isYesNo(evaluation)) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.EvaluationYesNo"));
    }
    return null;
  }

  private static AiProposalValidation validateSetActionLocation(AiProposal proposal) {
    AiProposalValidation nameRequired = requireActionName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    if (!AiProposalParamSupport.parseLocation(proposal).isValid()) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_LOCATION_NOT_INTEGERS));
    }
    return null;
  }

  private static AiProposalValidation validateClipboardActions(AiProposal proposal) {
    String xml = AiProposalXmlSupport.xmlParam(proposal);
    String error = AiProposalXmlSupport.validateWorkflowXml(xml);
    if (error != null) {
      return blocked(proposal, error);
    }
    if (AiProposalXmlSupport.containsSecrets(xml)) {
      return warning(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.XmlSecrets"));
    }
    return warning(
        proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.ClipboardPaste"));
  }

  private static AiProposalValidation validateReplaceAction(AiProposal proposal) {
    AiProposalValidation nameRequired = requireActionName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    String error =
        AiProposalXmlSupport.validateWorkflowXml(AiProposalXmlSupport.xmlParam(proposal));
    if (error != null) {
      return blocked(proposal, error);
    }
    return null;
  }

  private static AiProposalValidation validateAddWorkflowNote(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(WorkflowAiProposalEdits.TEXT))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.TextRequired"));
    }
    if (!AiProposalParamSupport.parseLocation(proposal).isValid()) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_LOCATION_NOT_INTEGERS));
    }
    return null;
  }

  private static AiProposalValidation fromCheck(AiProposal proposal, EditCheck check) {
    if (check.blocked()) {
      return blocked(proposal, check.message());
    }
    if (AiProposalTypes.of(proposal) == AiProposalTypes.REPLACE_ACTION
        && AiProposalXmlSupport.containsSecrets(AiProposalXmlSupport.xmlParam(proposal))) {
      return warning(
          proposal, BaseMessages.getString(PKG, "WorkflowAiProposalValidator.ReplaceSecrets"));
    }
    return check.isWarning() ? warning(proposal, check.message()) : ok(proposal);
  }

  private static AiProposalValidation ok(AiProposal proposal) {
    return validation(proposal, false, null, null);
  }

  private static AiProposalValidation warning(AiProposal proposal, String message) {
    return validation(proposal, false, null, message);
  }

  private static AiProposalValidation blocked(AiProposal proposal, String message) {
    return validation(proposal, true, message, null);
  }

  private static AiProposalValidation validation(
      AiProposal proposal, boolean blocked, String reason, String warning) {
    AiProposalValidation result = new AiProposalValidation();
    result.setProposalId(proposal != null ? proposal.getId() : null);
    result.setBlocked(blocked);
    result.setReason(reason);
    result.setWarning(warning);
    return result;
  }
}
