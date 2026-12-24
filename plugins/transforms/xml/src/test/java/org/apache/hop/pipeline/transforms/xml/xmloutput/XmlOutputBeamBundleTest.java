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

package org.apache.hop.pipeline.transforms.xml.xmloutput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.stream.Stream;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The files XML output writes per bundle in a Beam context. */
class XmlOutputBeamBundleTest {

  private TransformMockHelper<XmlOutputMeta, XmlOutputData> helper;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    helper = new TransformMockHelper<>("XmlOutputBeam", XmlOutputMeta.class, XmlOutputData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    when(helper.logChannelFactory.create(any())).thenReturn(helper.iLogChannel);
    when(helper.iLogChannel.getLogChannelId()).thenReturn("channel");
    when(helper.pipeline.isRunning()).thenReturn(true);
  }

  @AfterEach
  void tearDown() {
    helper.cleanUp();
  }

  /**
   * Every bundle writes a complete document of its own, named after the log channel id and the
   * bundle number, closed when the bundle ends.
   */
  @Test
  void writesADocumentPerBeamBundle(@TempDir Path tempDir) throws Exception {
    XmlOutputMeta meta = new XmlOutputMeta();
    meta.getFileDetails().setFileName(tempDir.resolve("out").toString());
    meta.getFileDetails().setExtension("xml");
    XmlOutputData data = new XmlOutputData();
    data.setBeamContext(true);
    data.setBeamBundleNr(1);
    helper.pipeline.setEngineBundleNr(1);
    XmlOutput transform =
        new XmlOutput(helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline);
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    BlockingRowSet input = new BlockingRowSet(16);
    transform.setInputRowSets(new ArrayList<>(Collections.singletonList(input)));
    transform.setOutputRowSets(new ArrayList<>());

    assertTrue(transform.init());
    assertTrue(Files.notExists(tempDir.resolve("out_channel_1.xml")), "opens with the first row");
    input.putRow(rowMeta, new Object[] {"a"});
    input.putRow(rowMeta, new Object[] {"b"});
    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    transform.finishBundle();
    data.setBeamBundleNr(2);
    input.putRow(rowMeta, new Object[] {"c"});
    assertTrue(transform.processRow());
    transform.finishBundle();
    input.setDone();
    while (transform.processRow()) {
      // keep going
    }
    transform.dispose();

    String first = Files.readString(tempDir.resolve("out_channel_1.xml"), StandardCharsets.UTF_8);
    String second = Files.readString(tempDir.resolve("out_channel_2.xml"), StandardCharsets.UTF_8);
    assertTrue(first.contains("<name>a</name>") && first.contains("<name>b</name>"), first);
    assertTrue(first.trim().endsWith("</Rows>"), first);
    assertTrue(second.contains("<name>c</name>") && !second.contains("<name>a</name>"), second);
    assertTrue(second.trim().endsWith("</Rows>"), second);
    try (Stream<Path> files = Files.list(tempDir)) {
      assertEquals(2, files.count());
    }
  }

  /**
   * Native Spark marks the transforms of a partition as running in a bundle, also the ones it runs
   * on one partition, but sets no engine bundle number: the file keeps its name, as before.
   */
  @Test
  void onNativeSparkTheFileKeepsItsName(@TempDir Path tempDir) throws Exception {
    XmlOutputMeta meta = new XmlOutputMeta();
    meta.getFileDetails().setFileName(tempDir.resolve("out").toString());
    meta.getFileDetails().setExtension("xml");
    XmlOutputData data = new XmlOutputData();
    data.setBeamContext(true);
    data.setBeamBundleNr(0);
    XmlOutput transform =
        new XmlOutput(helper.transformMeta, meta, data, 0, helper.pipelineMeta, helper.pipeline);
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("name"));
    BlockingRowSet input = new BlockingRowSet(16);
    transform.setInputRowSets(new ArrayList<>(Collections.singletonList(input)));
    transform.setOutputRowSets(new ArrayList<>());

    assertTrue(transform.init());
    input.putRow(rowMeta, new Object[] {"a"});
    input.putRow(rowMeta, new Object[] {"b"});
    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    transform.finishBundle();
    input.putRow(rowMeta, new Object[] {"c"});
    input.setDone();
    while (transform.processRow()) {
      // keep going
    }
    transform.dispose();

    String content = Files.readString(tempDir.resolve("out.xml"), StandardCharsets.UTF_8);
    assertTrue(
        content.contains("<name>a</name>")
            && content.contains("<name>b</name>")
            && content.contains("<name>c</name>"),
        content);
    try (Stream<Path> files = Files.list(tempDir)) {
      assertEquals(1, files.count());
    }
  }

  /** Outside a Beam context the name has no log channel id or bundle number. */
  @Test
  void theFileNameIsUnchangedOutsideBeam() {
    XmlOutputMeta meta = new XmlOutputMeta();
    meta.getFileDetails().setFileName("out");
    meta.getFileDetails().setExtension("xml");
    assertEquals("out.xml", meta.buildFilename(new Variables(), 0, 0, false));
    assertEquals("out_id_3.xml", meta.buildFilename(new Variables(), 0, 0, false, "_id_3"));
  }
}
