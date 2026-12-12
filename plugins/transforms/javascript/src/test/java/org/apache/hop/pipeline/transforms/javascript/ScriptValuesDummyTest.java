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

package org.apache.hop.pipeline.transforms.javascript;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.Metrics;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.engines.local.transaction.TransformCreatedXp;
import org.apache.hop.pipeline.transform.TransformInitThread;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.junit.jupiter.api.Test;

/** The stand-in transform the script tester runs takes extension data like any other. */
class ScriptValuesDummyTest {

  @Test
  void theConnectionGroupOfThePipelineIsPassedOn() throws Exception {
    ScriptValuesDummy dummy = new ScriptValuesDummy(new RowMeta(), new RowMeta());
    TransformMetaDataCombi combi = new TransformMetaDataCombi();
    combi.transform = dummy;
    Pipeline pipeline = mock(Pipeline.class);
    when(pipeline.getExtensionDataMap())
        .thenReturn(new HashMap<>(Map.of(Const.CONNECTION_GROUP, "group")));
    TransformInitThread initThread = mock(TransformInitThread.class);
    when(initThread.getCombi()).thenReturn(combi);
    when(initThread.getPipeline()).thenReturn(pipeline);

    new TransformCreatedXp()
        .callExtensionPoint(mock(ILogChannel.class), new Variables(), initThread);

    assertEquals("group", dummy.getExtensionDataMap().get(Const.CONNECTION_GROUP));
  }

  /**
   * The engine calls the log channel and the row set lists of every transform it runs without a
   * null check: the dummy hands out real ones instead of null.
   */
  @Test
  void theEngineGetsALogChannelAndRowSetListsToWorkWith() {
    ScriptValuesDummy dummy = new ScriptValuesDummy(new RowMeta(), new RowMeta());

    ILogChannel log = dummy.getLogChannel();
    assertNotNull(log);
    log.snap(Metrics.METRIC_TRANSFORM_INIT_START);

    IRowSet input = mock(IRowSet.class);
    IRowSet output = mock(IRowSet.class);
    dummy.addRowSetToInputRowSets(input);
    dummy.addRowSetToOutputRowSets(output);
    assertEquals(List.of(input), dummy.getInputRowSets());
    assertEquals(List.of(output), dummy.getOutputRowSets());

    assertTrue(dummy.getRowListeners().isEmpty());
    assertTrue(dummy.getRowToListeners().isEmpty());
  }
}
