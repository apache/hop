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
 *
 */
package org.apache.hop.pipeline.transforms.googleanalytics;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class GoogleAnalyticsTest {
  private TransformMockHelper<GoogleAnalyticsMeta, GoogleAnalyticsData> helper;
  private GoogleAnalytics transform;

  @BeforeEach
  void setUp() {
    helper =
        new TransformMockHelper<>("GA TEST", GoogleAnalyticsMeta.class, GoogleAnalyticsData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    transform =
        new GoogleAnalytics(
            helper.transformMeta,
            helper.iTransformMeta,
            helper.iTransformData,
            0,
            helper.pipelineMeta,
            helper.pipeline);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  @Test
  void initFailsWithoutKeyFileAndDisposeDoesNotThrow() {
    assertFalse(transform.init());
    verify(helper.iLogChannel).logError(contains("OAuth key file"));
    transform.dispose();
  }

  @Test
  void initLogsUnreadableKeyFileWithResolvedName() {
    transform.setVariable("KEY_DIR", "/nonexistent");
    when(helper.iTransformMeta.getOAuthKeyFile()).thenReturn("${KEY_DIR}/key.json");
    when(helper.iTransformMeta.getDimensions()).thenReturn("date");
    when(helper.iTransformMeta.getMetrics()).thenReturn("sessions");
    setQueryOptions();

    assertFalse(transform.init());
    verify(helper.iLogChannel).logError(contains("/nonexistent/key.json"), any(Throwable.class));
    transform.dispose();
  }

  @ParameterizedTest
  @ValueSource(strings = {"Property Id", "Start date", "End date"})
  void initFailsWithoutPropertyIdOrDate(String option) {
    when(helper.iTransformMeta.getOAuthKeyFile()).thenReturn("key.json");
    when(helper.iTransformMeta.getDimensions()).thenReturn("date");
    when(helper.iTransformMeta.getMetrics()).thenReturn("sessions");
    setQueryOptions();
    switch (option) {
      case "Property Id" -> when(helper.iTransformMeta.getGaProperty()).thenReturn("");
      case "Start date" -> when(helper.iTransformMeta.getStartDate()).thenReturn("");
      default -> when(helper.iTransformMeta.getEndDate()).thenReturn("");
    }

    assertFalse(transform.init());
    verify(helper.iLogChannel).logError(contains("'" + option + "' is not set"));
  }

  @Test
  void initReadsKeyFileThroughVfsAndLogsEmptyFile(@TempDir Path folder) throws Exception {
    String keyFile = Files.createFile(folder.resolve("key.json")).toUri().toString();
    when(helper.iTransformMeta.getOAuthKeyFile()).thenReturn(keyFile);
    when(helper.iTransformMeta.getDimensions()).thenReturn("date");
    when(helper.iTransformMeta.getMetrics()).thenReturn("sessions");
    setQueryOptions();

    assertFalse(transform.init());
    verify(helper.iLogChannel).logError(contains(keyFile), any(IllegalArgumentException.class));
    transform.dispose();
  }

  private void setQueryOptions() {
    when(helper.iTransformMeta.getGaProperty()).thenReturn("123");
    when(helper.iTransformMeta.getStartDate()).thenReturn("2026-01-01");
    when(helper.iTransformMeta.getEndDate()).thenReturn("2026-01-31");
  }
}
