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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ReferencedMetadataCheckerTest {

  private IHopMetadataProvider metadataProvider;
  private IHopMetadataSerializer<PipelineRunConfiguration> runConfigurations;
  private Variables variables;

  @BeforeEach
  @SuppressWarnings({"unchecked", "rawtypes"})
  void setUp() throws Exception {
    variables = new Variables();
    metadataProvider = mock(IHopMetadataProvider.class);
    when(metadataProvider.getMetadataClasses())
        .thenReturn((List) List.of(PipelineRunConfiguration.class, DatabaseMeta.class));
    runConfigurations = mock(IHopMetadataSerializer.class);
    when(metadataProvider.getSerializer(PipelineRunConfiguration.class))
        .thenReturn(runConfigurations);
    when(runConfigurations.exists(anyString()))
        .thenAnswer(inv -> "local".equals(inv.getArgument(0)));
    IHopMetadataSerializer<DatabaseMeta> connections = mock(IHopMetadataSerializer.class);
    when(metadataProvider.getSerializer(DatabaseMeta.class)).thenReturn(connections);
    when(connections.exists(anyString())).thenReturn(false);
  }

  static class RunsAPipeline {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.PIPELINE_RUN_CONFIG)
    String runConfiguration;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    String connection = "not-in-the-project";

    RunsAPipeline(String runConfiguration) {
      this.runConfiguration = runConfiguration;
    }
  }

  private List<ICheckResult> check(Object meta) {
    return ReferencedMetadataChecker.checkObject(
        meta, "Action", "Run it", null, variables, metadataProvider);
  }

  @Test
  void aRunConfigurationThatIsNotInTheProjectIsReported() {
    List<ICheckResult> remarks = check(new RunsAPipeline("remote"));

    assertEquals(1, remarks.size());
    ICheckResult remark = remarks.get(0);
    assertEquals(ReferencedMetadataChecker.ERROR_DOES_NOT_EXIST, remark.getErrorCode());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remark.getType());
    assertTrue(remark.getText().contains("'remote'"), remark.getText());
    assertTrue(remark.getText().contains("'Run it'"), remark.getText());
  }

  @Test
  void aRunConfigurationThatIsInTheProjectIsFine() {
    assertTrue(check(new RunsAPipeline("local")).isEmpty());
  }

  /** An empty run configuration means the default one, so it is not a missing reference. */
  @Test
  void anEmptyValueIsNotReported() {
    assertTrue(check(new RunsAPipeline("")).isEmpty());
    assertTrue(check(new RunsAPipeline(null)).isEmpty());
  }

  @Test
  void aVariableIsResolvedBeforeTheLookup() {
    variables.setVariable("RUN_CONFIG", "remote");
    assertEquals(1, check(new RunsAPipeline("${RUN_CONFIG}")).size());

    variables.setVariable("RUN_CONFIG", "local");
    assertTrue(check(new RunsAPipeline("${RUN_CONFIG}")).isEmpty());
  }

  /** A variable that is not set at design time can not be checked, so it is left alone. */
  @Test
  void anUnresolvedVariableIsSkipped() {
    assertTrue(check(new RunsAPipeline("${NOT_SET_HERE}")).isEmpty());
  }

  /** Database connections are checked by ReferencedDatabaseConnectionChecker, not here. */
  @Test
  void databaseConnectionsAreLeftToTheirOwnCheck() {
    for (ICheckResult remark : check(new RunsAPipeline("local"))) {
      assertTrue(!remark.getText().contains("not-in-the-project"), remark.getText());
    }
  }

  @Test
  void metadataThatCanNotBeReadIsReportedAsNotVerified() throws Exception {
    when(runConfigurations.exists(anyString())).thenThrow(new HopException("folder is gone"));

    List<ICheckResult> remarks = check(new RunsAPipeline("remote"));

    assertEquals(1, remarks.size());
    assertEquals(ReferencedMetadataChecker.INFO_NOT_VERIFIED, remarks.get(0).getErrorCode());
    assertEquals(ICheckResult.TYPE_RESULT_COMMENT, remarks.get(0).getType());
  }

  @Test
  void withoutMetadataNothingIsChecked() {
    assertTrue(
        ReferencedMetadataChecker.checkObject(
                new RunsAPipeline("remote"), "Action", "Run it", null, variables, null)
            .isEmpty());
  }
}
