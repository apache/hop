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
package org.apache.hop.pipeline.transforms.cassandrasstableoutput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.pipeline.transforms.cassandrasstableoutput.writer.AbstractSSTableWriter;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SSTableOutputTest {
  private static TransformMockHelper<SSTableOutputMeta, SSTableOutputData> helper;

  @BeforeAll
  static void setUp() throws HopException {
    HopEnvironment.init();
    helper =
        new TransformMockHelper<>(
            "SSTableOutputIT", SSTableOutputMeta.class, SSTableOutputData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.logChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
    when(helper.pipeline.getVariableNames()).thenReturn(new String[0]);
  }

  @AfterAll
  static void classTearDown() {
    // Cleanup class setup
    helper.cleanUp();
  }

  @TempDir Path tempDir;

  private SSTableOutput createTransform() {
    return new SSTableOutput(
        helper.transformMeta,
        helper.iTransformMeta,
        helper.data,
        0,
        helper.pipelineMeta,
        helper.pipeline);
  }

  @Test
  void testTransformCanBeCreated() {
    assertNotNull(createTransform());
  }

  @Test
  void testOutputDirectoryAsPlainPath() throws Exception {
    Path folder = tempDir.resolve("plain");
    String result = createTransform().getLocalOutputDirectory(folder.toString());
    assertTrue(Files.isDirectory(folder));
    assertEquals(folder.toRealPath(), Path.of(result).toRealPath());
  }

  @Test
  void testOutputDirectoryAsFileUri() throws Exception {
    Path folder = tempDir.resolve("uri");
    String result = createTransform().getLocalOutputDirectory(folder.toUri().toString());
    assertTrue(Files.isDirectory(folder));
    assertEquals(folder.toRealPath(), Path.of(result).toRealPath());
  }

  @Test
  void testEmptyOutputDirectoryUsesTempFolder() throws Exception {
    String result = createTransform().getLocalOutputDirectory("");
    assertEquals(
        Path.of(System.getProperty("java.io.tmpdir")).toRealPath(), Path.of(result).toRealPath());
  }

  @Test
  void testOutputDirectoryThatIsAFile() throws Exception {
    Path file = Files.createFile(tempDir.resolve("a-file"));
    SSTableOutput transform = createTransform();
    String path = file.toString();
    assertThrows(HopException.class, () -> transform.getLocalOutputDirectory(path));
  }

  @Test
  void testOutputDirectoryNotLocal() {
    SSTableOutput transform = createTransform();
    assertThrows(HopException.class, () -> transform.getLocalOutputDirectory("ram:///sstables"));
  }

  @Test
  void testFinishWriterFailsWhenCloseFails() throws Exception {
    SSTableOutput transform = createTransform();
    AbstractSSTableWriter writer = mock(AbstractSSTableWriter.class);
    doThrow(new RuntimeException("disk full")).when(writer).close();
    transform.writer = writer;
    assertThrows(HopException.class, transform::finishWriter);
    assertNull(transform.writer);
  }
}
