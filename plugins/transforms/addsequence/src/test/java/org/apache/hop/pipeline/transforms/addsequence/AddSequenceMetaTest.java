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

package org.apache.hop.pipeline.transforms.addsequence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.SqlStatement;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.validation.ReferencedDatabaseConnectionChecker;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.InlineChainingCost;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transforms.loadsave.LoadSaveTester;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class AddSequenceMetaTest {

  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeAll
  static void setUpBeforeClass() throws HopException {
    HopEnvironment.init();
  }

  @Test
  void testSerialization() throws HopException {
    List<String> attributes =
        Arrays.asList(
            "valueName",
            "databaseUsed",
            "connection",
            "schemaName",
            "sequenceName",
            "counterUsed",
            "counterName",
            "startAt",
            "incrementBy",
            "maxValue",
            "configurationTransform",
            "startField",
            "endField",
            "incrementField");

    LoadSaveTester<AddSequenceMeta> loadSaveTester =
        new LoadSaveTester<>(
            AddSequenceMeta.class,
            attributes,
            new HashMap<>(),
            new HashMap<>(),
            new HashMap<>(),
            new HashMap<>());
    loadSaveTester.testSerialization();
  }

  @Test
  void inlineChainingRequiresCounterOnlyWithoutConfigurationInput() {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    new PipelineMeta().addTransform(new TransformMeta("Add sequence", meta));
    assertTrue(meta.supportsInlineChaining());

    meta.setConfigurationTransform("Max query");
    assertFalse(meta.supportsInlineChaining());
    meta.setConfigurationTransform(null);

    meta.setDatabaseUsed(true);
    assertFalse(meta.supportsInlineChaining(), "Both modes enabled");
    meta.setCounterUsed(false);
    assertFalse(meta.supportsInlineChaining(), "Database only");
    meta.setDatabaseUsed(false);
    assertFalse(meta.supportsInlineChaining(), "Neither mode enabled");
  }

  @Test
  void estimatesInlineCostForCounterAndDatabaseModes() {
    final var meta = new AddSequenceMeta();
    final var variables = new Variables();
    meta.setDefault();
    assertEquals(InlineChainingCost.LIGHT, meta.estimateInlineChainingCost(variables));

    meta.setConfigurationTransform("Max query");
    assertEquals(InlineChainingCost.HEAVY, meta.estimateInlineChainingCost(variables));

    meta.setConfigurationTransform(null);
    meta.setCounterUsed(false);
    meta.setDatabaseUsed(true);
    assertEquals(InlineChainingCost.HEAVY, meta.estimateInlineChainingCost(variables));
  }

  @Test
  void inlineChainingRequiresAnUnsharedCounter() {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    assertFalse(meta.supportsInlineChaining(), "Cannot assess sharing without a pipeline");
    TransformMeta owner = new TransformMeta("Add sequence", meta);
    PipelineMeta pipeline = new PipelineMeta();
    pipeline.addTransform(owner);

    owner.setCopies(2);
    assertFalse(meta.supportsInlineChaining());
    owner.setCopiesString("${COPIES}");
    assertFalse(meta.supportsInlineChaining());
    owner.setCopies(1);
    assertTrue(meta.supportsInlineChaining());

    AddSequenceMeta peer = new AddSequenceMeta();
    peer.setDefault();
    peer.setCounterName("${COUNTER_NAME}");
    pipeline.addTransform(new TransformMeta("Other sequence", peer));
    assertFalse(meta.supportsInlineChaining(), "Peer name can resolve to the output field");
    assertFalse(peer.supportsInlineChaining());
    peer.setCounterUsed(false);
    peer.setDatabaseUsed(true);
    assertTrue(meta.supportsInlineChaining());
  }

  @Test
  void testSetDefault() {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();

    assertEquals("valuename", meta.getValueName());
    assertFalse(meta.isDatabaseUsed());
    assertTrue(meta.isCounterUsed());
    assertEquals("", meta.getSchemaName());
    assertEquals("SEQ_", meta.getSequenceName());
    assertNull(meta.getCounterName());
    assertEquals("1", meta.getStartAt());
    assertEquals("1", meta.getIncrementBy());
    assertEquals("999999999", meta.getMaxValue());
  }

  @Test
  void testGettersAndSetters() {
    AddSequenceMeta meta = new AddSequenceMeta();

    meta.setValueName("test_seq");
    assertEquals("test_seq", meta.getValueName());

    meta.setDatabaseUsed(true);
    assertTrue(meta.isDatabaseUsed());

    meta.setCounterUsed(false);
    assertFalse(meta.isCounterUsed());

    meta.setConnection("db_conn");
    assertEquals("db_conn", meta.getConnection());

    meta.setSchemaName("schema1");
    assertEquals("schema1", meta.getSchemaName());

    meta.setSequenceName("seq1");
    assertEquals("seq1", meta.getSequenceName());

    meta.setCounterName("counter1");
    assertEquals("counter1", meta.getCounterName());

    // Test string setters
    meta.setStartAt("10");
    assertEquals("10", meta.getStartAt());

    meta.setIncrementBy("5");
    assertEquals("5", meta.getIncrementBy());

    meta.setMaxValue("1000");
    assertEquals("1000", meta.getMaxValue());

    // Test long setters
    meta.setStartAtByValue(100L);
    assertEquals("100", meta.getStartAt());

    meta.setIncrementByValue(10L);
    assertEquals("10", meta.getIncrementBy());

    meta.setMaxValueByValue(10000L);
    assertEquals("10000", meta.getMaxValue());

    meta.setConfigurationTransform("Max query");
    assertEquals("Max query", meta.getConfigurationTransform());
    meta.setStartField("start_value");
    assertEquals("start_value", meta.getStartField());
    meta.setEndField("end_value");
    assertEquals("end_value", meta.getEndField());
    meta.setIncrementField("increment_value");
    assertEquals("increment_value", meta.getIncrementField());
  }

  @Test
  void testClone() {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setValueName("test_value");
    meta.setDatabaseUsed(true);
    meta.setConnection("test_connection");
    meta.setStartAt("100");

    AddSequenceMeta cloned = (AddSequenceMeta) meta.clone();

    assertNotNull(cloned);
    assertEquals(meta.getValueName(), cloned.getValueName());
    assertEquals(meta.isDatabaseUsed(), cloned.isDatabaseUsed());
    assertEquals(meta.getConnection(), cloned.getConnection());
    assertEquals(meta.getStartAt(), cloned.getStartAt());

    meta.setConfigurationTransform("Max query");
    meta.setStartField("start_value");
    meta.setEndField("end_value");
    meta.setIncrementField("increment_value");
    cloned = (AddSequenceMeta) meta.clone();
    assertEquals("Max query", cloned.getConfigurationTransform());
    assertEquals("start_value", cloned.getStartField());
    assertEquals("end_value", cloned.getEndField());
    assertEquals("increment_value", cloned.getIncrementField());
  }

  @Test
  void configurationTransformIsAnInfoStream() {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setConfigurationTransform("Max query");
    meta.setStartField("start_value");
    meta.setEndField("end_value");
    meta.setIncrementField("increment_value");

    TransformMeta source = new TransformMeta();
    source.setName("Max query");
    meta.searchInfoAndTargetTransforms(List.of(source));

    assertEquals(1, meta.getTransformIOMeta().getInfoStreams().size());
    IStream stream = meta.getTransformIOMeta().getInfoStreams().get(0);
    assertEquals(source, stream.getTransformMeta());
    assertEquals("Max query", stream.getSubject());
    assertTrue(meta.isConfigurationFromTransform());
    assertTrue(meta.excludeFromRowLayoutVerification());

    meta.handleStreamSelection(stream);
    assertEquals("Max query", meta.getConfigurationTransform());

    meta.resetTransformIoMeta();
    assertEquals(1, meta.getTransformIOMeta().getInfoStreams().size());
    assertEquals(source, meta.getTransformIOMeta().getInfoStreams().get(0).getTransformMeta());

    meta.setDatabaseUsed(true);
    meta.setCounterUsed(false);
    meta.searchInfoAndTargetTransforms(List.of(source));
    assertNull(meta.getTransformIOMeta().getInfoStreams().get(0).getTransformMeta());
    assertFalse(meta.isConfigurationFromTransform());
    assertFalse(meta.excludeFromRowLayoutVerification());
  }

  @Test
  void checkReportsConfigurationTransformProblems() throws Exception {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setConfigurationTransform("Max query");
    TransformMeta transformMeta = new TransformMeta("Add sequence", meta);

    List<ICheckResult> missingFields = new ArrayList<>();
    meta.check(
        missingFields,
        null,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        null,
        new Variables(),
        metadataProviderThatCannotLoad());
    assertTrue(
        missingFields.stream()
            .anyMatch(
                remark ->
                    remark.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && remark
                            .getText()
                            .equals(
                                BaseMessages.getString(
                                    AddSequenceMeta.class,
                                    "AddSequenceMeta.CheckResult.ConfigurationFieldsMissing"))));

    meta.setStartField("start_value");
    meta.setEndField("end_value");
    meta.setIncrementField("increment_value");
    PipelineMeta pipelineMeta = mock(PipelineMeta.class);
    when(pipelineMeta.findTransform("Max query")).thenReturn(null);
    List<ICheckResult> missingTransform = new ArrayList<>();
    meta.check(
        missingTransform,
        pipelineMeta,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        null,
        new Variables(),
        metadataProviderThatCannotLoad());
    assertTrue(
        missingTransform.stream()
            .anyMatch(
                remark ->
                    remark.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && remark.getText().contains("Max query")));

    TransformMeta source = new TransformMeta();
    source.setName("Max query");
    when(pipelineMeta.findTransform("Max query")).thenReturn(source);
    RowMeta info = new RowMeta();
    info.addValueMeta(new ValueMetaInteger("start_value"));
    info.addValueMeta(new ValueMetaInteger("other"));
    List<ICheckResult> missingInfoFields = new ArrayList<>();
    meta.check(
        missingInfoFields,
        pipelineMeta,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        info,
        new Variables(),
        metadataProviderThatCannotLoad());
    assertTrue(
        missingInfoFields.stream()
            .anyMatch(
                remark ->
                    remark.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && remark.getText().contains("end_value")
                        && remark.getText().contains("increment_value")));

    info.addValueMeta(new ValueMetaInteger("end_value"));
    info.addValueMeta(new ValueMetaInteger("increment_value"));
    List<ICheckResult> ok = new ArrayList<>();
    meta.check(
        ok,
        pipelineMeta,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        info,
        new Variables(),
        metadataProviderThatCannotLoad());
    assertTrue(
        ok.stream()
            .anyMatch(
                remark ->
                    remark.getType() == ICheckResult.TYPE_RESULT_OK
                        && remark
                            .getText()
                            .equals(
                                BaseMessages.getString(
                                    AddSequenceMeta.class,
                                    "AddSequenceMeta.CheckResult.ConfigurationFieldsFound"))));
    assertTrue(ok.stream().noneMatch(remark -> remark.getType() == ICheckResult.TYPE_RESULT_ERROR));
  }

  /**
   * A distributing configuration transform only sends its single row to the first copy of Add
   * Sequence. Verify has to say so before the other copies fail at runtime.
   */
  @Test
  void checkReportsADistributedConfigurationRowWithMultipleCopies() throws Exception {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setConfigurationTransform("Max query");
    meta.setStartField("start_value");
    meta.setEndField("end_value");
    meta.setIncrementField("increment_value");
    TransformMeta transformMeta = new TransformMeta("Add sequence", meta);
    TransformMeta source = new TransformMeta();
    source.setName("Max query");
    source.setDistributes(true);
    PipelineMeta pipelineMeta = mock(PipelineMeta.class);
    when(pipelineMeta.findTransform("Max query")).thenReturn(source);
    // Copies are only resolved against variables for a transform in a pipeline.
    transformMeta.setParentPipelineMeta(pipelineMeta);
    String distributed =
        BaseMessages.getString(
            AddSequenceMeta.class,
            "AddSequenceMeta.CheckResult.ConfigurationRowDistributed",
            "Max query");

    // One copy: distributing is fine.
    assertFalse(hasError(meta, pipelineMeta, transformMeta, distributed));

    // Several copies, also from a variable, and the source distributes: an error.
    transformMeta.setCopiesString("${COPIES}");
    assertTrue(hasError(meta, pipelineMeta, transformMeta, distributed));

    // Several copies, and the source copies its rows to every copy: fine.
    source.setDistributes(false);
    assertFalse(hasError(meta, pipelineMeta, transformMeta, distributed));
  }

  private boolean hasError(
      AddSequenceMeta meta, PipelineMeta pipelineMeta, TransformMeta transformMeta, String text)
      throws Exception {
    Variables variables = new Variables();
    variables.setVariable("COPIES", "3");
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        null,
        variables,
        metadataProviderThatCannotLoad());
    return remarks.stream()
        .anyMatch(
            remark ->
                remark.getType() == ICheckResult.TYPE_RESULT_ERROR
                    && remark.getText().equals(text));
  }

  /**
   * Issue #8561. The default Add Sequence uses a counter and has no connection. That must not be
   * reported as a missing database connection, and verify must not try to load one.
   */
  @Test
  void counterSequenceDoesNotWarnAboutAMissingConnection() throws Exception {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    assertFalse(meta.isDatabaseConnectionUsed("connection"));

    IHopMetadataProvider provider = metadataProviderThatCannotLoad();
    List<ICheckResult> remarks =
        ReferencedDatabaseConnectionChecker.checkObject(
            meta, "Transform", "Add sequence", null, new Variables(), provider);

    assertTrue(remarks.isEmpty());

    TransformMeta transformMeta = new TransformMeta("Add sequence", meta);
    List<ICheckResult> checked = new ArrayList<>();
    meta.check(
        checked,
        null,
        transformMeta,
        null,
        new String[] {"Generate rows"},
        new String[0],
        null,
        new Variables(),
        provider);

    assertEquals(1, checked.size());
    assertEquals(ICheckResult.TYPE_RESULT_OK, checked.get(0).getType());

    SqlStatement sql = meta.getSqlStatements(new Variables(), null, transformMeta, null, provider);
    assertNotNull(sql);
    assertNull(sql.getSql());
    assertFalse(sql.hasError());
  }

  /** Selecting a database sequence with no connection still has to be reported. */
  @Test
  void databaseSequenceWithoutAConnectionIsReported() throws Exception {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setDatabaseUsed(true);
    meta.setCounterUsed(false);
    assertTrue(meta.isDatabaseConnectionUsed("connection"));

    IHopMetadataProvider provider = metadataProviderThatCannotLoad();
    List<ICheckResult> remarks =
        ReferencedDatabaseConnectionChecker.checkObject(
            meta, "Transform", "Add sequence", null, new Variables(), provider);

    assertEquals(1, remarks.size());
    assertEquals(
        ReferencedDatabaseConnectionChecker.ERROR_NOT_ASSIGNED, remarks.get(0).getErrorCode());

    TransformMeta transformMeta = new TransformMeta("Add sequence", meta);
    SqlStatement sql = meta.getSqlStatements(new Variables(), null, transformMeta, null, provider);
    assertTrue(sql.hasError());
    assertEquals(
        BaseMessages.getString(
            AddSequenceMeta.class, "AddSequenceMeta.ErrorMessage.NoConnectionDefined"),
        sql.getError());
  }

  @SuppressWarnings("unchecked")
  private static IHopMetadataProvider metadataProviderThatCannotLoad() throws HopException {
    IHopMetadataProvider provider = mock(IHopMetadataProvider.class);
    IHopMetadataSerializer<DatabaseMeta> serializer = mock(IHopMetadataSerializer.class);
    when(provider.getSerializer(DatabaseMeta.class)).thenReturn(serializer);
    when(serializer.load(nullable(String.class)))
        .thenThrow(new HopException("you need to specify the name of the metadata object to load"));
    return provider;
  }
}
