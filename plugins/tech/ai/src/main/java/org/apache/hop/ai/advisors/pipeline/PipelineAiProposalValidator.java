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

package org.apache.hop.ai.advisors.pipeline;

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
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;

/**
 * Validates AI pipeline proposals against the open graph before the user applies them.
 *
 * <p>The proposal's own parameters are checked here: that the ones a type needs are there, and that
 * locations are numbers and flags Y or N. What the change does to the pipeline (names that exist or
 * are taken, hops that close a loop, a replacement of another plugin) is checked by {@link
 * PipelineEditor}, the same as for any other edit.
 */
public final class PipelineAiProposalValidator {
  private static final String CONST_LOCATION_NOT_INTEGERS =
      "PipelineAiProposalValidator.LocationNotIntegers";
  private static final String CONST_TRANSFORM_NAME_REQUIRED =
      "PipelineAiProposalValidator.TransformNameRequired";

  private static final Class<?> PKG = PipelineAiProposalValidator.class;

  private PipelineAiProposalValidator() {}

  public static List<AiProposalValidation> validate(
      PipelineMeta pipelineMeta, List<AiProposal> proposals) {
    return validate(pipelineMeta, proposals, null);
  }

  public static List<AiProposalValidation> validate(
      PipelineMeta pipelineMeta,
      List<AiProposal> proposals,
      IHopMetadataProvider metadataProvider) {
    List<AiProposalValidation> results = new ArrayList<>();
    if (proposals == null) {
      return results;
    }
    // The proposals that pass the checks here become edits, which the editor checks as one batch:
    // a transform added by one proposal exists for the next.
    List<PipelineEdit> edits = new ArrayList<>();
    List<Integer> editProposals = new ArrayList<>();
    for (int i = 0; i < proposals.size(); i++) {
      AiProposal proposal = proposals.get(i);
      AiProposalValidation result = validateParameters(pipelineMeta, proposal, metadataProvider);
      if (result == null) {
        try {
          edits.add(PipelineAiProposalEdits.toEdit(proposal, pipelineMeta));
          editProposals.add(i);
        } catch (Exception e) {
          result =
              blocked(
                  proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.InvalidXml"));
        }
      }
      results.add(result);
    }
    if (!edits.isEmpty()) {
      List<EditCheck> checks = PipelineEditor.check(pipelineMeta, edits, metadataProvider);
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
      PipelineMeta pipelineMeta, AiProposal proposal, IHopMetadataProvider metadataProvider) {
    AiProposalTypes type = AiProposalTypes.of(proposal);
    if (type == null) {
      return blocked(
          proposal,
          Utils.isEmpty(proposal.getType())
              ? BaseMessages.getString(PKG, "PipelineAiProposalValidator.NoType")
              : BaseMessages.getString(
                  PKG, "PipelineAiProposalValidator.UnknownType", proposal.getType()));
    }
    if (!type.isPipelineType()) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.NotOwnType", type));
    }
    if (pipelineMeta == null) {
      return blocked(proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.NoGraph"));
    }
    return switch (type) {
      case ADD_TRANSFORM -> validateAddTransform(proposal);
      case DELETE_TRANSFORM, CONFIGURE_TRANSFORM -> requireTransformName(proposal);
      case RENAME_TRANSFORM -> validateRenameTransform(proposal);
      case ADD_PIPELINE_HOP -> validateAddPipelineHop(proposal);
      case DELETE_PIPELINE_HOP -> requireHopEnds(proposal);
      case SET_TRANSFORM_LOCATION -> validateSetTransformLocation(proposal);
      case ADD_PIPELINE_NOTE -> validateAddPipelineNote(proposal);
      case CLIPBOARD_TRANSFORMS -> validateClipboardTransforms(proposal);
      case REPLACE_TRANSFORM -> validateReplaceTransform(proposal);
      case CLIPBOARD_METADATA, SAVE_METADATA ->
          AiMetadataProposalSupport.validate(proposal, metadataProvider);
      default ->
          blocked(
              proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.UnsupportedType"));
    };
  }

  private static AiProposalValidation validateAddTransform(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.TRANSFORM_PLUGIN_ID))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.PluginIdRequired"));
    }
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.NAME))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.NameRequired"));
    }
    if (!AiProposalParamSupport.parseLocation(proposal).isValid()) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_LOCATION_NOT_INTEGERS));
    }
    String xml = AiProposalXmlSupport.xmlParam(proposal);
    if (!Utils.isEmpty(xml)) {
      String xmlError = AiProposalXmlSupport.validatePipelineXml(xml);
      if (xmlError != null) {
        return blocked(proposal, xmlError);
      }
    }
    return null;
  }

  private static AiProposalValidation requireTransformName(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.TRANSFORM_NAME))) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_TRANSFORM_NAME_REQUIRED));
    }
    return null;
  }

  private static AiProposalValidation validateRenameTransform(AiProposal proposal) {
    AiProposalValidation nameRequired = requireTransformName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.NEW_NAME))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.NewNameRequired"));
    }
    return null;
  }

  private static AiProposalValidation requireHopEnds(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.FROM_TRANSFORM))
        || Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.TO_TRANSFORM))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.HopEndsRequired"));
    }
    return null;
  }

  private static AiProposalValidation validateAddPipelineHop(AiProposal proposal) {
    AiProposalValidation endsRequired = requireHopEnds(proposal);
    if (endsRequired != null) {
      return endsRequired;
    }
    String enabled = proposal.parameter(PipelineAiProposalEdits.ENABLED);
    if (!Utils.isEmpty(enabled) && !AiProposalParamSupport.isYesNo(enabled)) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.EnabledYesNo"));
    }
    return null;
  }

  private static AiProposalValidation validateSetTransformLocation(AiProposal proposal) {
    AiProposalValidation nameRequired = requireTransformName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    if (!AiProposalParamSupport.parseLocation(proposal).isValid()) {
      return blocked(proposal, BaseMessages.getString(PKG, CONST_LOCATION_NOT_INTEGERS));
    }
    return null;
  }

  private static AiProposalValidation validateClipboardTransforms(AiProposal proposal) {
    String xml = AiProposalXmlSupport.xmlParam(proposal);
    String error = AiProposalXmlSupport.validatePipelineXml(xml);
    if (error != null) {
      return blocked(proposal, error);
    }
    if (AiProposalXmlSupport.containsSecrets(xml)) {
      return warning(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.XmlSecrets"));
    }
    return warning(
        proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.ClipboardPaste"));
  }

  private static AiProposalValidation validateReplaceTransform(AiProposal proposal) {
    AiProposalValidation nameRequired = requireTransformName(proposal);
    if (nameRequired != null) {
      return nameRequired;
    }
    String error =
        AiProposalXmlSupport.validatePipelineXml(AiProposalXmlSupport.xmlParam(proposal));
    if (error != null) {
      return blocked(proposal, error);
    }
    return null;
  }

  private static AiProposalValidation validateAddPipelineNote(AiProposal proposal) {
    if (Utils.isEmpty(proposal.parameter(PipelineAiProposalEdits.TEXT))) {
      return blocked(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.TextRequired"));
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
    if (AiProposalTypes.of(proposal) == AiProposalTypes.REPLACE_TRANSFORM
        && AiProposalXmlSupport.containsSecrets(AiProposalXmlSupport.xmlParam(proposal))) {
      return warning(
          proposal, BaseMessages.getString(PKG, "PipelineAiProposalValidator.ReplaceSecrets"));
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
