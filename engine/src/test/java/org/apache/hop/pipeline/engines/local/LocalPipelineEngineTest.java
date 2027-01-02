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

package org.apache.hop.pipeline.engines.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.core.JsonFactory;
import lombok.Setter;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.json.simple.JSONObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class LocalPipelineEngineTest {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void readsNumericAndQuotedOverflowLimits(final boolean quoted) throws Exception {
    final var config =
        readLocalConfig(
            """
            "buffer_deadlock_batch_rows":%1$s37%1$s,
            "future_object":{"buffer_deadlock_batch_rows":"unused"},
            "buffer_deadlock_max_rows":%1$s1234%1$s,
            "buffer_deadlock_credit_rows":%1$s19%1$s,
            "buffer_deadlock_low_water_percent":%1$s15%1$s
            """
                .formatted(quoted ? "\"" : ""));
    assertEquals("37", config.getBufferDeadlockBatchRows());
    assertEquals("1234", config.getBufferDeadlockMaxRows());
    assertEquals("19", config.getBufferDeadlockCreditRows());
    assertEquals("15", config.getBufferDeadlockLowWaterPercent());

    final var local = localJson(saveLocalConfig(config));
    assertEquals(37, local.get("buffer_deadlock_batch_rows"));
    assertEquals(1234, local.get("buffer_deadlock_max_rows"));
    assertEquals(19, local.get("buffer_deadlock_credit_rows"));
    assertEquals(15, local.get("buffer_deadlock_low_water_percent"));
  }

  @Test
  void overflowPolicyRoundTripsAndIntOnlyReaderSkipsAlternateKeys() throws Exception {
    final var defaults = readLocalConfig("\"future_scalar\":123");
    assertFalse(defaults.isBufferDeadlockEagerSpill());
    assertEquals("4096", defaults.getBufferDeadlockBatchRows());
    assertEquals("0", defaults.getBufferDeadlockMaxRows());
    assertEquals("0", defaults.getBufferDeadlockCreditRows());
    assertEquals("50", defaults.getBufferDeadlockLowWaterPercent());

    final var config =
        readLocalConfig(
            """
            "detect_buffer_deadlocks":false,"mitigate_buffer_deadlocks":true,
            "buffer_deadlock_spill_directory":"spill",
            "buffer_deadlock_batch_rows":"${SPILL_BATCH_ROWS}",
            "buffer_deadlock_max_rows":"2147483648"
            """);
    config.setBufferDeadlockCreditRows(" +019 ");
    config.setBufferDeadlockLowWaterPercent("15");
    config.setBufferDeadlockEagerSpill(true);

    final var json = saveLocalConfig(config.clone());
    final var local = localJson(json);
    assertFalse(local.containsKey("buffer_deadlock_batch_rows"));
    assertFalse(local.containsKey("buffer_deadlock_max_rows"));
    assertEquals("${SPILL_BATCH_ROWS}", local.get("buffer_deadlock_batch_rows_expression"));
    assertEquals("2147483648", local.get("buffer_deadlock_max_rows_expression"));

    final var loaded =
        (LocalPipelineRunConfiguration)
            readJson(PipelineRunConfiguration.class, json.toJSONString())
                .getEngineRunConfiguration();
    assertFalse(loaded.isDetectBufferDeadlocks());
    assertTrue(loaded.isMitigateBufferDeadlocks());
    assertEquals("spill", loaded.getBufferDeadlockSpillDirectory());
    assertTrue(loaded.isBufferDeadlockEagerSpill());
    assertEquals("${SPILL_BATCH_ROWS}", loaded.getBufferDeadlockBatchRows());
    assertEquals("2147483648", loaded.getBufferDeadlockMaxRows());
    assertEquals("19", loaded.getBufferDeadlockCreditRows());
    assertEquals("15", loaded.getBufferDeadlockLowWaterPercent());

    // Primitive int fields exercise the same strict numeric-token path as the older reader.
    final var legacy = readJson(IntOnlyOverflowLimits.class, local.toJSONString());
    assertEquals(256, legacy.batchRows);
    assertEquals(0, legacy.maxRows);
    assertEquals(19, legacy.creditRows);
    assertEquals(15, legacy.lowWaterPercent);
  }

  @Test
  void alternateKeyTakesPrecedenceInEitherOrder() throws Exception {
    final var config =
        readLocalConfig(
            """
            "buffer_deadlock_batch_rows_expression":"${SPILL_BATCH_ROWS}",
            "buffer_deadlock_batch_rows":37,
            "buffer_deadlock_max_rows":"1234",
            "buffer_deadlock_max_rows_expression":"null",
            "buffer_deadlock_credit_rows_expression":null,
            "buffer_deadlock_credit_rows":19,
            "buffer_deadlock_low_water_percent":15,
            "buffer_deadlock_low_water_percent_expression":""
            """);
    assertEquals("${SPILL_BATCH_ROWS}", config.getBufferDeadlockBatchRows());
    assertEquals("null", config.getBufferDeadlockMaxRows());
    assertNull(config.getBufferDeadlockCreditRows());
    assertEquals("", config.getBufferDeadlockLowWaterPercent());

    final var local = localJson(saveLocalConfig(config));
    assertFalse(local.containsKey("buffer_deadlock_credit_rows"));
    assertTrue(local.containsKey("buffer_deadlock_credit_rows_expression"));
    assertNull(local.get("buffer_deadlock_credit_rows_expression"));
    assertEquals("null", local.get("buffer_deadlock_max_rows_expression"));
    assertEquals("", local.get("buffer_deadlock_low_water_percent_expression"));
  }

  private static LocalPipelineRunConfiguration readLocalConfig(final String properties)
      throws Exception {
    return (LocalPipelineRunConfiguration)
        readJson(
                PipelineRunConfiguration.class,
                "{\"engineRunConfiguration\":{\"Local\":{" + properties + "}}}")
            .getEngineRunConfiguration();
  }

  private static JSONObject saveLocalConfig(final LocalPipelineRunConfiguration config)
      throws HopException {
    final var wrapper = new PipelineRunConfiguration();
    wrapper.setEngineRunConfiguration(config);
    return new JsonMetadataParser<>(PipelineRunConfiguration.class, new MemoryMetadataProvider())
        .getJsonObject(wrapper);
  }

  private static JSONObject localJson(final JSONObject json) {
    return (JSONObject) ((JSONObject) json.get("engineRunConfiguration")).get("Local");
  }

  private static <T extends IHopMetadata> T readJson(final Class<T> type, final String json)
      throws Exception {
    final var parser = new JsonMetadataParser<>(type, new MemoryMetadataProvider());
    try (var input = new JsonFactory().createParser(json)) {
      input.nextToken();
      return parser.loadJsonObject(type, input);
    }
  }

  @Setter
  public static final class IntOnlyOverflowLimits extends HopMetadataBase {
    @HopMetadataProperty(key = "buffer_deadlock_batch_rows")
    private int batchRows = 256;

    @HopMetadataProperty(key = "buffer_deadlock_max_rows")
    private int maxRows;

    @HopMetadataProperty(key = "buffer_deadlock_credit_rows")
    private int creditRows;

    @HopMetadataProperty(key = "buffer_deadlock_low_water_percent")
    private int lowWaterPercent = 50;
  }

  @Test
  void resolvesAdaptiveLimitsDuringPreparation() throws HopException {
    final var pipeline = new BufferPolicyEngine();
    pipeline.setVariable("TEST_SPILL_BATCH", " 37 ");
    pipeline.setVariable("TEST_SPILL_MAX", "1234");
    pipeline.setVariable("TEST_SPILL_CREDIT", "19");
    pipeline.setVariable("TEST_SPILL_LOW", "99");
    final var config = pipeline.localConfiguration();
    config.setBufferDeadlockBatchRows("${TEST_SPILL_BATCH}");
    config.setBufferDeadlockMaxRows("${TEST_SPILL_MAX}");
    config.setBufferDeadlockCreditRows("${TEST_SPILL_CREDIT}");
    config.setBufferDeadlockLowWaterPercent("${TEST_SPILL_LOW}");

    pipeline.prepareExecution();

    assertEquals(new AdaptiveRowSet.Limits(37, 1234, 19, 99), pipeline.limits());
    assertEquals("${TEST_SPILL_BATCH}", config.getBufferDeadlockBatchRows());
  }

  @ParameterizedTest
  @CsvSource({
    ", , , ",
    "'', typo, ${UNSET_SPILL_CREDIT_FOR_TEST}, 100",
    "0, -1, -2, -3",
    "2147483648, 2147483648, 2147483648, typo",
  })
  void invalidAdaptiveLimitsFallBackToDefaults(
      final String batch, final String max, final String credit, final String low)
      throws HopException {
    final var pipeline = new BufferPolicyEngine();
    final var config = pipeline.localConfiguration();
    config.setBufferDeadlockBatchRows(batch);
    config.setBufferDeadlockMaxRows(max);
    config.setBufferDeadlockCreditRows(credit);
    config.setBufferDeadlockLowWaterPercent(low);

    pipeline.prepareExecution();

    assertEquals(new AdaptiveRowSet.Limits(4096, 0, 0, 50), pipeline.limits());
  }

  @Test
  void singleThreadedExecutionClearsAndSkipsBufferDeadlockConfiguration() throws HopException {
    final var pipeline = new BufferPolicyEngine();
    pipeline.setPipelineType(PipelineMeta.PipelineType.SingleThreaded);
    pipeline.localConfiguration().setBufferDeadlockSpillDirectory("not-used");
    pipeline.setBufferDeadlockSpillDirectory("previous-policy");

    pipeline.prepareExecution();

    assertNull(pipeline.limits());
    assertNull(pipeline.getBufferDeadlockSpillDirectory());
    assertTrue(pipeline.getBufferDeadlockSpillHops().isEmpty());
  }

  private static final class BufferPolicyEngine extends LocalPipelineEngine {
    private BufferPolicyEngine() {
      super(new PipelineMeta());
    }

    private LocalPipelineRunConfiguration localConfiguration() {
      return (LocalPipelineRunConfiguration)
          getPipelineRunConfiguration().getEngineRunConfiguration();
    }

    private AdaptiveRowSet.Limits limits() {
      return overflowLimits;
    }
  }

  @BeforeAll
  static void beforeClass() throws HopException {
    HopEnvironment.init();
  }

  /**
   * Transforms acquire resources (database connections, files, ...) in init(). When the preparation
   * of the pipeline fails after that init() the transform threads are never started, so nothing
   * else will ever release them. See issue #5970.
   */
  @Test
  void transformsAreDisposedWhenPreparationFailsAfterInit() {
    LocalPipelineEngine pipeline =
        spy(
            new LocalPipelineEngine(new PipelineMeta()) {
              @Override
              public void addTransformExecutionSamplers() throws HopException {
                throw new HopException("Unable to attach the samplers");
              }
            });
    pipeline.setLogChannel(mock(ILogChannel.class));

    HopException exception = assertThrows(HopException.class, pipeline::prepareExecution);

    assertTrue(exception.getMessage().contains("Unable to attach the samplers"));
    verify(pipeline).disposeInitializedTransforms();
    assertTrue(pipeline.isFinished(), "The pipeline should be flagged as finished");
  }

  /**
   * Issue #3861: a pipeline that fails after preparation used to be reported as a clean finish,
   * with nothing on the status page to say why it never produced a row.
   */
  @Test
  void preparationFailureAfterInitIsReportedAsAnError() {
    LocalPipelineEngine pipeline =
        new LocalPipelineEngine(new PipelineMeta()) {
          @Override
          public void addTransformExecutionSamplers() throws HopException {
            throw new HopException("Unable to attach the samplers");
          }
        };
    pipeline.setLogChannel(mock(ILogChannel.class));

    assertThrows(HopException.class, pipeline::prepareExecution);

    assertTrue(pipeline.getErrors() > 0, "The failure should be counted as an error");
    assertTrue(
        pipeline.getStatusDescription().contains("with errors"), pipeline.getStatusDescription());
    assertTrue(
        logOf(pipeline).contains("Unable to attach the samplers"),
        "The failure should be in the pipeline log: " + logOf(pipeline));
  }

  /**
   * Issue #3861: when preparation fails part way through, the pipeline is left flagged as preparing
   * and so never reaches a terminal state. A Hop server keeps such an object in its map forever,
   * because the timer that purges stale objects only collects finished or stopped ones.
   */
  @Test
  void preparationFailureLeavesThePipelineInATerminalState() {
    LocalPipelineEngine pipeline =
        new LocalPipelineEngine(new PipelineMeta()) {
          @Override
          public void activateParameters(IVariables variables) {
            throw new IllegalStateException("Preparation blew up half way through");
          }
        };
    pipeline.setLogChannel(mock(ILogChannel.class));

    assertThrows(IllegalStateException.class, pipeline::prepareExecution);

    assertFalse(pipeline.isPreparing(), "A failed preparation may not stay flagged as preparing");
    assertFalse(
        pipeline.isInitializing(), "A failed preparation may not stay flagged as initializing");
    assertTrue(pipeline.isStopped(), "A failed preparation should leave a terminal state");
    assertEquals(Pipeline.STRING_STOPPED, pipeline.getStatusDescription());
    assertTrue(
        logOf(pipeline).contains("Preparation blew up half way through"),
        "The failure should be in the pipeline log: " + logOf(pipeline));
  }

  @Test
  void disposeInitializedTransformsDisposesEveryTransform() throws Exception {
    LocalPipelineEngine pipeline = new LocalPipelineEngine(new PipelineMeta());
    pipeline.setLogChannel(mock(ILogChannel.class));
    pipeline.prepareExecution();

    // One transform which fails to clean up shouldn't keep the others from doing so.
    //
    TransformMetaDataCombi failing =
        combi("failing", ComponentExecutionStatus.STATUS_IDLE, new RuntimeException("Oops"));
    TransformMetaDataCombi initialized =
        combi("initialized", ComponentExecutionStatus.STATUS_IDLE, null);
    TransformMetaDataCombi notInitialized =
        combi("not-initialized", ComponentExecutionStatus.STATUS_STOPPED, null);
    pipeline.getTransforms().add(failing);
    pipeline.getTransforms().add(initialized);
    pipeline.getTransforms().add(notInitialized);

    pipeline.disposeInitializedTransforms();

    verify(failing.transform).dispose();
    verify(initialized.transform).dispose();
    verify(notInitialized.transform).dispose();

    assertEquals(ComponentExecutionStatus.STATUS_HALTED, failing.data.getStatus());
    assertEquals(ComponentExecutionStatus.STATUS_HALTED, initialized.data.getStatus());
    assertEquals(
        ComponentExecutionStatus.STATUS_STOPPED,
        notInitialized.data.getStatus(),
        "A transform which never initialized should keep its stopped status");
  }

  private TransformMetaDataCombi combi(
      String name, ComponentExecutionStatus status, RuntimeException disposeError) {
    ITransform transform = mock(ITransform.class);
    if (disposeError != null) {
      doThrow(disposeError).when(transform).dispose();
    }
    ITransformData data = new BaseTransformData() {};
    data.setStatus(status);

    TransformMetaDataCombi combi = new TransformMetaDataCombi();
    combi.transformName = name;
    combi.transform = transform;
    combi.data = data;
    return combi;
  }

  /** The pipeline log as a Hop server would serve it on the status page. */
  private static String logOf(LocalPipelineEngine pipeline) {
    return HopLogStore.getAppender().getBuffer(pipeline.getLogChannelId(), false).toString();
  }
}
