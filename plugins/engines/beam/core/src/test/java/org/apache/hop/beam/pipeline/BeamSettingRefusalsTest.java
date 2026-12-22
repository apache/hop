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

package org.apache.hop.beam.pipeline;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

class BeamSettingRefusalsTest {

  private final IVariables variables = new Variables();

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  private static Node transform(String settings) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlString("<transform>" + settings + "</transform>"), "transform");
  }

  @Test
  void abortWithARowThreshold() throws Exception {
    assertNotNull(
        BeamSettingRefusals.abort(transform("<row_threshold>50</row_threshold>"), variables, true));
    assertNull(
        BeamSettingRefusals.abort(transform("<row_threshold>0</row_threshold>"), variables, true));
    assertNull(BeamSettingRefusals.abort(transform(""), variables, true));
  }

  @Test
  void aThresholdFromAVariable() throws Exception {
    variables.setVariable("THRESHOLD", "10");
    assertNotNull(
        BeamSettingRefusals.abort(
            transform("<row_threshold>${THRESHOLD}</row_threshold>"), variables, true));
  }

  @Test
  void executorsThatGroupRows() throws Exception {
    assertNull(
        BeamSettingRefusals.executorGroups(
            transform("<group_size>1</group_size>"), variables, true));
    assertNotNull(
        BeamSettingRefusals.executorGroups(
            transform("<group_size>10</group_size>"), variables, true));
    // Empty: all rows in one group, run at the end of the input
    assertNotNull(BeamSettingRefusals.executorGroups(transform("<group_size/>"), variables, true));
    assertNotNull(
        BeamSettingRefusals.executorGroups(
            transform("<group_size>1</group_size><group_field>k</group_field>"), variables, true));
    assertNotNull(
        BeamSettingRefusals.executorGroups(
            transform("<group_size>1</group_size><group_time>1000</group_time>"), variables, true));
  }

  @Test
  void dimensionLookupThatUpdates() throws Exception {
    assertNotNull(
        BeamSettingRefusals.dimensionUpdate(transform("<update>Y</update>"), variables, true));
    assertNull(
        BeamSettingRefusals.dimensionUpdate(transform("<update>N</update>"), variables, true));
  }

  @Test
  void combinationLookupWithKeysFromTheTableMaximum() throws Exception {
    assertNotNull(
        BeamSettingRefusals.combinationKeysFromTableMax(
            transform(
                "<fields><return><creation_method>tablemax</creation_method></return></fields>"),
            variables,
            true));
    assertNotNull(
        BeamSettingRefusals.combinationKeysFromTableMax(
            transform("<fields><return><creation_method/></return></fields>"), variables, true));
    assertNull(
        BeamSettingRefusals.combinationKeysFromTableMax(
            transform(
                "<fields><return><creation_method>sequence</creation_method></return></fields>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.combinationKeysFromTableMax(
            transform(
                "<fields><return><creation_method>autoinc</creation_method></return></fields>"),
            variables,
            true));
  }

  @Test
  void randomValueWithASeed() throws Exception {
    assertNotNull(BeamSettingRefusals.randomSeed(transform("<seed>42</seed>"), variables, true));
    assertNull(BeamSettingRefusals.randomSeed(transform("<seed/>"), variables, true));
  }

  @Test
  void snsNotifyOnce() throws Exception {
    assertNotNull(BeamSettingRefusals.snsOnce(transform(""), variables, true));
    assertNotNull(
        BeamSettingRefusals.snsOnce(
            transform("<notify_point>Send once with first row</notify_point>"), variables, true));
    assertNull(
        BeamSettingRefusals.snsOnce(
            transform("<notify_point>Send for each row (be careful!)</notify_point>"),
            variables,
            true));
  }

  @Test
  void tableOutputTruncatingWhenThereAreRows() throws Exception {
    assertNotNull(
        BeamSettingRefusals.truncateWhenRows(
            transform("<truncate>Y</truncate><only_when_have_rows>Y</only_when_have_rows>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.truncateWhenRows(
            transform("<truncate>Y</truncate><only_when_have_rows>N</only_when_have_rows>"),
            variables,
            true));
  }

  @Test
  void mongoOutputThatTruncates() throws Exception {
    assertNotNull(
        BeamSettingRefusals.mongoTruncate(transform("<truncate>Y</truncate>"), variables, true));
    assertNull(
        BeamSettingRefusals.mongoTruncate(transform("<truncate>N</truncate>"), variables, true));
  }

  @Test
  void statementsThatRunOnceWithAnInputHop() throws Exception {
    Node once = transform("<execute_each_row>N</execute_each_row>");
    assertNotNull(BeamSettingRefusals.execSqlOnce(once, variables, true));
    assertNull(BeamSettingRefusals.execSqlOnce(once, variables, false));
    assertNull(
        BeamSettingRefusals.execSqlOnce(
            transform("<execute_each_row>Y</execute_each_row>"), variables, true));

    Node staticCommand = transform("<dynamicCommandField>N</dynamicCommandField>");
    assertNotNull(BeamSettingRefusals.sshOnce(staticCommand, variables, true));
    assertNull(BeamSettingRefusals.sshOnce(staticCommand, variables, false));
  }

  @Test
  void deletingADocumentBeforeTheUpsert() throws Exception {
    assertNotNull(
        BeamSettingRefusals.deleteBeforeUpsert(
            transform("<deleteDocumentBeforeUpsert>Y</deleteDocumentBeforeUpsert>"),
            variables,
            true));
    assertNull(BeamSettingRefusals.deleteBeforeUpsert(transform(""), variables, true));
  }

  @Test
  void textChunkerWithoutADocumentId() throws Exception {
    assertNotNull(BeamSettingRefusals.chunkerDocumentId(transform(""), variables, true));
    assertNull(
        BeamSettingRefusals.chunkerDocumentId(
            transform("<sourceDocumentIdField>doc</sourceDocumentIdField>"), variables, true));
  }

  @Test
  void jsonOutputBlocksOfRows() throws Exception {
    assertNotNull(
        BeamSettingRefusals.jsonBlocks(
            transform(
                "<operation_type>outputvalue</operation_type><nrRowsInBloc>10</nrRowsInBloc>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.jsonBlocks(
            transform("<operation_type>outputvalue</operation_type><nrRowsInBloc>1</nrRowsInBloc>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.jsonBlocks(
            transform(
                "<operation_type>writetofile</operation_type><nrRowsInBloc>10</nrRowsInBloc>"),
            variables,
            true));
  }

  @Test
  void scriptsWithAnEndScript() throws Exception {
    assertNotNull(
        BeamSettingRefusals.javascriptEndScript(
            transform(
                "<jsScripts><jsScript><jsScript_type>0</jsScript_type></jsScript>"
                    + "<jsScript><jsScript_type>2</jsScript_type></jsScript></jsScripts>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.javascriptEndScript(
            transform(
                "<jsScripts><jsScript><jsScript_type>0</jsScript_type></jsScript></jsScripts>"),
            variables,
            true));
    assertNotNull(
        BeamSettingRefusals.scriptEndScript(
            transform("<scripts><script><scriptType>2</scriptType></script></scripts>"),
            variables,
            true));
    assertNull(
        BeamSettingRefusals.scriptEndScript(
            transform("<scripts><script><scriptType>0</scriptType></script></scripts>"),
            variables,
            true));
  }

  @Test
  void excelWriterThatAddsToAnExistingFile() throws Exception {
    assertNotNull(
        BeamSettingRefusals.excelReuseFile(
            transform("<file><if_file_exists>reuse</if_file_exists></file>"), variables, true));
    assertNull(
        BeamSettingRefusals.excelReuseFile(
            transform("<file><if_file_exists>new</if_file_exists></file>"), variables, true));
  }

  /** A transform the checks don't know runs, whatever its settings. */
  @Test
  void otherTransformsAreNotChecked() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta dummy = new TransformMeta("dummy", new DummyMeta());
    dummy.setTransformPluginId("Dummy");
    pipelineMeta.addTransform(dummy);

    assertNull(BeamSettingRefusals.refusal(pipelineMeta, dummy, variables));
  }

  /** The refusal names the transform, and an input hop counts. */
  @Test
  void theRefusalNamesTheTransform() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta source = new TransformMeta("source", new DummyMeta());
    TransformMeta script = new TransformMeta("run once", new DummyMeta());
    script.setTransformPluginId("ExecSql");
    pipelineMeta.addTransform(source);
    pipelineMeta.addTransform(script);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, script));

    // Dummy has no execute_each_row: the statement runs once, and there is an input hop
    String refusal = BeamSettingRefusals.refusal(pipelineMeta, script, variables);

    assertNotNull(refusal);
    assertTrue(refusal.startsWith("Transform 'run once': Execute SQL script"), refusal);
  }
}
