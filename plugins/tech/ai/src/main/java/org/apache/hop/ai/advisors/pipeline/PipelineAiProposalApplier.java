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
import org.apache.hop.ai.engine.AiProposalTypes;
import org.apache.hop.ai.engine.AiProposalUndo;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.ui.hopgui.HopGui;

/**
 * Applies validated AI proposals to an open pipeline, through {@link PipelineEditor}: all of them
 * or none, undone in one step.
 */
public final class PipelineAiProposalApplier {

  private static final Class<?> PKG = PipelineAiProposalApplier.class;

  private PipelineAiProposalApplier() {}

  public static void apply(PipelineMeta pipelineMeta, List<AiProposal> proposals)
      throws HopException {
    apply(pipelineMeta, proposals, null);
  }

  public static void apply(PipelineMeta pipelineMeta, List<AiProposal> proposals, HopGui hopGui)
      throws HopException {
    apply(
        pipelineMeta,
        proposals,
        hopGui,
        pipelineMeta != null ? pipelineMeta.getMetadataProvider() : null);
  }

  public static void apply(
      PipelineMeta pipelineMeta,
      List<AiProposal> proposals,
      HopGui hopGui,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    if (pipelineMeta == null) {
      throw new HopException(BaseMessages.getString(PKG, "PipelineAiProposalApplier.NoPipeline"));
    }
    if (proposals == null || proposals.isEmpty()) {
      return;
    }
    List<PipelineEdit> edits = new ArrayList<>();
    for (AiProposal proposal : AiProposalTypes.inApplyOrder(proposals)) {
      PipelineEdit edit = PipelineAiProposalEdits.toEdit(proposal, pipelineMeta);
      if (edit != null) {
        edits.add(edit);
      }
    }
    PipelineEditor.apply(
        pipelineMeta, edits, metadataProvider, AiProposalUndo.listener(hopGui, pipelineMeta));
  }
}
