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

package org.apache.hop.reflection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.reflection.pipeline.transform.PipelineLoggingMeta;
import org.apache.hop.reflection.workflow.transform.WorkflowLoggingMeta;
import org.junit.jupiter.api.Test;

/**
 * The parameters and variables fields of Pipeline Logging and Workflow Logging: off by default, and
 * when on, right after the status description, before the transform or action fields.
 */
class LoggingFieldsTest {

  @Test
  void pipelineLoggingHasNoNewFieldsByDefault() throws Exception {
    PipelineLoggingMeta meta = new PipelineLoggingMeta();
    meta.setDefault();

    List<String> names = fieldNames(meta);

    assertFalse(meta.isIncludingParameters());
    assertFalse(meta.isIncludingVariables());
    assertFalse(names.contains("pipelineParameters"));
    assertFalse(names.contains("pipelineVariables"));
    assertEquals("transformName", names.get(names.indexOf("pipelineStatusDescription") + 1));
  }

  @Test
  void pipelineLoggingFieldsFollowTheStatusDescription() throws Exception {
    PipelineLoggingMeta meta = new PipelineLoggingMeta();
    meta.setDefault();
    meta.setIncludingParameters(true);
    meta.setVariablesPattern("${LOG_VARIABLES}");

    IRowMeta rowMeta = fields(meta);
    int status = rowMeta.indexOfValue("pipelineStatusDescription");

    assertEquals("pipelineParameters", rowMeta.getValueMeta(status + 1).getName());
    assertEquals(IValueMeta.TYPE_JSON, rowMeta.getValueMeta(status + 1).getType());
    assertEquals("pipelineVariables", rowMeta.getValueMeta(status + 2).getName());
    assertEquals(IValueMeta.TYPE_JSON, rowMeta.getValueMeta(status + 2).getType());
    assertEquals("transformName", rowMeta.getValueMeta(status + 3).getName());
  }

  @Test
  void pipelineLoggingVariablesOnly() throws Exception {
    PipelineLoggingMeta meta = new PipelineLoggingMeta();
    meta.setDefault();
    meta.setVariablesPattern(".*");

    List<String> names = fieldNames(meta);

    assertTrue(names.contains("pipelineVariables"));
    assertFalse(names.contains("pipelineParameters"));
  }

  @Test
  void workflowLoggingHasNoNewFieldsByDefault() throws Exception {
    WorkflowLoggingMeta meta = new WorkflowLoggingMeta();
    meta.setDefault();

    List<String> names = fieldNames(meta);

    assertFalse(names.contains("workflowParameters"));
    assertFalse(names.contains("workflowVariables"));
    assertEquals("actionName", names.get(names.indexOf("workflowStatusDescription") + 1));
  }

  @Test
  void workflowLoggingFieldsFollowTheStatusDescription() throws Exception {
    WorkflowLoggingMeta meta = new WorkflowLoggingMeta();
    meta.setDefault();
    meta.setIncludingParameters(true);
    meta.setVariablesPattern("LOG_.*");

    IRowMeta rowMeta = fields(meta);
    int status = rowMeta.indexOfValue("workflowStatusDescription");

    assertEquals("workflowParameters", rowMeta.getValueMeta(status + 1).getName());
    assertEquals(IValueMeta.TYPE_JSON, rowMeta.getValueMeta(status + 1).getType());
    assertEquals("workflowVariables", rowMeta.getValueMeta(status + 2).getName());
    assertEquals(IValueMeta.TYPE_JSON, rowMeta.getValueMeta(status + 2).getType());
    assertEquals("actionName", rowMeta.getValueMeta(status + 3).getName());
  }

  @Test
  void checkReportsAnInvalidPattern() {
    PipelineLoggingMeta pipelineMeta = new PipelineLoggingMeta();
    pipelineMeta.setVariablesPattern("LOG_(.*");
    WorkflowLoggingMeta workflowMeta = new WorkflowLoggingMeta();
    workflowMeta.setVariablesPattern("LOG_(.*");

    assertEquals(1, check(pipelineMeta).size());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, check(pipelineMeta).get(0).getType());
    assertEquals(1, check(workflowMeta).size());
  }

  @Test
  void checkAcceptsAValidPatternOrOneOnlyTheLoggedPipelineSets() {
    PipelineLoggingMeta meta = new PipelineLoggingMeta();
    meta.setVariablesPattern("LOG_.*");
    assertTrue(check(meta).isEmpty());

    meta.setVariablesPattern("${LOG_VARIABLES}");
    assertTrue(check(meta).isEmpty());

    meta.setVariablesPattern(null);
    assertTrue(check(meta).isEmpty());
  }

  private static List<ICheckResult> check(BaseTransformMeta<?, ?> meta) {
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(remarks, null, null, null, null, null, null, new Variables(), null);
    return remarks;
  }

  private static IRowMeta fields(BaseTransformMeta<?, ?> meta) throws Exception {
    IRowMeta rowMeta = new RowMeta();
    meta.getFields(rowMeta, "log", null, null, new Variables(), null);
    return rowMeta;
  }

  private static List<String> fieldNames(BaseTransformMeta<?, ?> meta) throws Exception {
    return Arrays.asList(fields(meta).getFieldNames());
  }
}
