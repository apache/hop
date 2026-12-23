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

import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.ai.engine.AiProposalParamSupport;
import org.apache.hop.ai.engine.AiProposalTypes;
import org.apache.hop.ai.engine.AiProposalXmlSupport;
import org.apache.hop.ai.engine.AiTransformConfigSupport;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Turns AI pipeline proposals into the engine's {@link PipelineEdit}s. */
final class PipelineAiProposalEdits {
  private static final Class<?> PKG = PipelineAiProposalEdits.class;

  static final String TRANSFORM_PLUGIN_ID = "transformPluginId";
  static final String NAME = "name";
  static final String TRANSFORM_NAME = "transformName";
  static final String NEW_NAME = "newName";
  static final String FROM_TRANSFORM = "fromTransform";
  static final String TO_TRANSFORM = "toTransform";
  static final String ENABLED = "enabled";
  static final String TEXT = "text";

  private PipelineAiProposalEdits() {}

  /**
   * The edit a proposal asks for, or null for a proposal that does not change the pipeline (a
   * clipboard or metadata proposal, which the workbench handles).
   */
  static PipelineEdit toEdit(AiProposal proposal, PipelineMeta pipelineMeta) throws HopException {
    AiProposalTypes type = AiProposalTypes.of(proposal);
    if (type == null || type.isWorkbenchOwned()) {
      return null;
    }
    AiProposalParamSupport.Location location = AiProposalParamSupport.parseLocation(proposal);
    return switch (type) {
      case ADD_TRANSFORM -> {
        String xml = AiProposalXmlSupport.xmlParam(proposal);
        yield new PipelineEdit.AddTransform(
            proposal.parameter(NAME),
            proposal.parameter(TRANSFORM_PLUGIN_ID),
            location.x(),
            location.y(),
            Utils.isEmpty(xml) ? null : AiProposalXmlSupport.firstTransformXml(xml),
            AiTransformConfigSupport.properties(proposal));
      }
      case DELETE_TRANSFORM -> new PipelineEdit.DeleteTransform(proposal.parameter(TRANSFORM_NAME));
      case RENAME_TRANSFORM ->
          new PipelineEdit.RenameTransform(
              proposal.parameter(TRANSFORM_NAME), proposal.parameter(NEW_NAME));
      case CONFIGURE_TRANSFORM ->
          new PipelineEdit.ConfigureTransform(
              proposal.parameter(TRANSFORM_NAME),
              AiTransformConfigSupport.properties(
                  proposal, transformClass(pipelineMeta, proposal.parameter(TRANSFORM_NAME))));
      case REPLACE_TRANSFORM ->
          new PipelineEdit.ReplaceTransform(
              proposal.parameter(TRANSFORM_NAME),
              AiProposalXmlSupport.firstTransformXml(AiProposalXmlSupport.requireXml(proposal)));
      case SET_TRANSFORM_LOCATION ->
          new PipelineEdit.SetTransformLocation(
              proposal.parameter(TRANSFORM_NAME), location.x(), location.y());
      case ADD_PIPELINE_HOP ->
          new PipelineEdit.AddHop(
              proposal.parameter(FROM_TRANSFORM),
              proposal.parameter(TO_TRANSFORM),
              AiProposalParamSupport.parseEnabled(proposal.parameter(ENABLED)));
      case DELETE_PIPELINE_HOP ->
          new PipelineEdit.DeleteHop(
              proposal.parameter(FROM_TRANSFORM), proposal.parameter(TO_TRANSFORM));
      case ADD_PIPELINE_NOTE ->
          new PipelineEdit.AddNote(
              proposal.parameter(TEXT),
              location.x(),
              location.y(),
              optionalSize(proposal.parameter("width")),
              optionalSize(proposal.parameter("height")));
      default ->
          throw new HopException(
              BaseMessages.getString(PKG, "PipelineAiProposalApplier.UnsupportedType", type));
    };
  }

  /** A note width or height; null keeps the note's default, as a value that is not a number. */
  private static Integer optionalSize(String value) {
    int size = AiProposalParamSupport.parseOptionalSize(value, Integer.MIN_VALUE);
    return size == Integer.MIN_VALUE ? null : size;
  }

  /**
   * The metadata class of an existing transform, so its aliases resolve against its real schema.
   */
  private static Class<?> transformClass(PipelineMeta pipelineMeta, String name) {
    if (pipelineMeta == null || Utils.isEmpty(name)) {
      return null;
    }
    TransformMeta transform = pipelineMeta.findTransform(name);
    if (transform == null || transform.getTransform() == null) {
      return null;
    }
    return transform.getTransform().getClass();
  }
}
