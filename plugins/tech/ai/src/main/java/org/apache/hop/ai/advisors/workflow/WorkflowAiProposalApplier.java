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
import org.apache.hop.ai.engine.AiProposalTypes;
import org.apache.hop.ai.engine.AiProposalUndo;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;

/**
 * Applies validated AI proposals to an open workflow, through {@link WorkflowEditor}: all of them
 * or none, undone in one step.
 */
public final class WorkflowAiProposalApplier {

  private static final Class<?> PKG = WorkflowAiProposalApplier.class;

  private WorkflowAiProposalApplier() {}

  public static void apply(WorkflowMeta workflowMeta, List<AiProposal> proposals)
      throws HopException {
    apply(workflowMeta, proposals, null);
  }

  public static void apply(WorkflowMeta workflowMeta, List<AiProposal> proposals, HopGui hopGui)
      throws HopException {
    apply(
        workflowMeta,
        proposals,
        hopGui,
        workflowMeta != null ? workflowMeta.getMetadataProvider() : null,
        null);
  }

  public static void apply(
      WorkflowMeta workflowMeta,
      List<AiProposal> proposals,
      HopGui hopGui,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    apply(workflowMeta, proposals, hopGui, metadataProvider, null);
  }

  public static void apply(
      WorkflowMeta workflowMeta,
      List<AiProposal> proposals,
      HopGui hopGui,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    if (workflowMeta == null) {
      throw new HopException(BaseMessages.getString(PKG, "WorkflowAiProposalApplier.NoWorkflow"));
    }
    if (proposals == null || proposals.isEmpty()) {
      return;
    }
    List<WorkflowEdit> edits = new ArrayList<>();
    for (AiProposal proposal : AiProposalTypes.inApplyOrder(proposals)) {
      WorkflowEdit edit = WorkflowAiProposalEdits.toEdit(proposal, workflowMeta);
      if (edit != null) {
        edits.add(edit);
      }
    }
    WorkflowEditor.apply(
        workflowMeta,
        edits,
        metadataProvider,
        variables,
        AiProposalUndo.listener(hopGui, workflowMeta));
  }
}
