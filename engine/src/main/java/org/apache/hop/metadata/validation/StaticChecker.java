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

package org.apache.hop.metadata.validation;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.workflow.WorkflowMeta;

/**
 * The checks a pipeline or workflow can get without running anything: its structure, and whether
 * the database connections and other metadata objects it names exist.
 *
 * <p>Unlike Hop's verify, this runs no transform or action {@code check()}, so it never connects to
 * a database and gives the same answer on a server as in Hop GUI. Verify runs these checks too, as
 * part of its own.
 */
public final class StaticChecker {

  private StaticChecker() {}

  /**
   * Check a pipeline without running any transform check.
   *
   * @param pipelineMeta the pipeline, may be null
   * @param variables to resolve names that use variables, may be null
   * @param metadataProvider the metadata to look names up in; without it, references are not
   *     checked
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkPipeline(
      PipelineMeta pipelineMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    List<ICheckResult> remarks =
        new ArrayList<>(PipelineStructureChecker.checkPipeline(pipelineMeta));
    remarks.addAll(
        ReferencedDatabaseConnectionChecker.checkPipeline(
            pipelineMeta, variables, metadataProvider));
    remarks.addAll(
        ReferencedMetadataChecker.checkPipeline(pipelineMeta, variables, metadataProvider));
    return remarks;
  }

  /**
   * Check a workflow without running any action check.
   *
   * @param workflowMeta the workflow, may be null
   * @param variables to resolve names that use variables, may be null
   * @param metadataProvider the metadata to look names up in; without it, references are not
   *     checked
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkWorkflow(
      WorkflowMeta workflowMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    List<ICheckResult> remarks =
        new ArrayList<>(WorkflowStructureChecker.checkWorkflow(workflowMeta));
    remarks.addAll(
        ReferencedDatabaseConnectionChecker.checkWorkflow(
            workflowMeta, variables, metadataProvider));
    remarks.addAll(
        ReferencedMetadataChecker.checkWorkflow(workflowMeta, variables, metadataProvider));
    return remarks;
  }
}
