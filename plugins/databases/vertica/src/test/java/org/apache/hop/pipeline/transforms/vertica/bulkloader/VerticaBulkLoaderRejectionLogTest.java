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

package org.apache.hop.pipeline.transforms.vertica.bulkloader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * Every line of the exceptions file starts with the time the row was rejected. Copies of the
 * transform reject rows at the same time, each into its own file, and none may garble the time
 * another one writes.
 */
class VerticaBulkLoaderRejectionLogTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final DateTimeFormatter TIMESTAMP =
      DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm:ss");

  @TempDir Path folder;

  private TransformMockHelper<VerticaBulkLoaderMeta, VerticaBulkLoaderData> mockHelper;

  @BeforeAll
  static void setUpBeforeClass() throws HopException {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() {
    mockHelper =
        new TransformMockHelper<>(
            "Vertica bulk loader", VerticaBulkLoaderMeta.class, VerticaBulkLoaderData.class);
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
    when(mockHelper.logChannelFactory.create(any())).thenReturn(mockHelper.iLogChannel);
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  @Test
  void copiesRejectingAtOnceWriteTheirOwnTime() throws Exception {
    int copies = 6;
    int rejections = 200;
    List<VerticaBulkLoader> loaders = new ArrayList<>();
    List<Path> logs = new ArrayList<>();
    for (int copy = 0; copy < copies; copy++) {
      Path log = folder.resolve("exceptions-" + copy + ".txt");
      VerticaBulkLoaderMeta meta = new VerticaBulkLoaderMeta();
      meta.setExceptionsFileName(log.toString());
      VerticaBulkLoader loader =
          new VerticaBulkLoader(
              mockHelper.transformMeta,
              meta,
              new VerticaBulkLoaderData(),
              copy,
              mockHelper.pipelineMeta,
              mockHelper.pipeline);
      loader.initializeLogFiles();
      loaders.add(loader);
      logs.add(log);
    }

    LocalDateTime before = LocalDateTime.now().truncatedTo(ChronoUnit.SECONDS);
    ExecutorService pool = Executors.newFixedThreadPool(copies);
    try {
      List<Callable<Void>> work = new ArrayList<>();
      for (VerticaBulkLoader loader : loaders) {
        work.add(
            () -> {
              for (int i = 0; i < rejections; i++) {
                loader.writeExceptionRejectionLogs(
                    new HopValueException("rejected", new IllegalArgumentException("bad value")),
                    new Object[] {i});
              }
              return null;
            });
      }
      for (Future<Void> done : pool.invokeAll(work)) {
        done.get();
      }
    } finally {
      pool.shutdownNow();
      for (VerticaBulkLoader loader : loaders) {
        loader.closeLogFiles();
      }
    }
    LocalDateTime after = LocalDateTime.now().plusSeconds(1);

    List<String> garbled = new ArrayList<>();
    for (Path log : logs) {
      for (String line : Files.readAllLines(log)) {
        if (line.isEmpty()) {
          continue;
        }
        String stamp = line.length() < 19 ? line : line.substring(0, 19);
        try {
          LocalDateTime time = LocalDateTime.parse(stamp, TIMESTAMP);
          if (time.isBefore(before) || time.isAfter(after)) {
            garbled.add(line);
          }
        } catch (DateTimeParseException e) {
          garbled.add(line);
        }
      }
    }
    assertTrue(Files.size(logs.get(0)) > 0, "the copies wrote their rejections");
    assertEquals(List.of(), garbled.stream().limit(5).toList(), garbled.size() + " garbled lines");
  }
}
