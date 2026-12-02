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

package org.apache.hop.spark.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.mapping.SimpleMappingMeta;
import org.apache.hop.pipeline.transforms.multimapping.MultiMappingMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Which transform settings need all rows on one partition, in their order (#9898). */
class SparkOneOrderedStreamTest {

  @TempDir Path folder;

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  private static TransformMeta withXml(String pluginId, String xml) {
    TransformMeta transformMeta =
        new TransformMeta(
            pluginId,
            new DummyMeta() {
              @Override
              public String getXml() {
                return xml;
              }
            });
    transformMeta.setTransformPluginId(pluginId);
    return transformMeta;
  }

  private static boolean needed(String pluginId, String xml) throws HopException {
    return needed(pluginId, xml, new Variables());
  }

  private static boolean needed(String pluginId, String xml, IVariables variables)
      throws HopException {
    return SparkGenericTransformHandler.needsOneOrderedStream(withXml(pluginId, xml), variables);
  }

  @Test
  void transformsThatCombineWholeInputs() throws Exception {
    for (String combinesInputs :
        new String[] {"Append", "StreamSchema", "SortedMerge", "JoinRows"}) {
      assertTrue(needed(combinesInputs, ""), combinesInputs);
    }
  }

  @Test
  void abortCountsTheRowsOfTheWholeStream() throws Exception {
    assertTrue(needed("Abort", "<row_threshold>500</row_threshold>"));
    assertFalse(
        needed("Abort", "<row_threshold>0</row_threshold>"),
        "the first row aborts, on any partition");
    Variables variables = new Variables();
    variables.setVariable("THRESHOLD", "10");
    assertTrue(needed("Abort", "<row_threshold>${THRESHOLD}</row_threshold>", variables));
  }

  @Test
  void executorsGroupRowsUnlessEveryRowRunsOnItsOwn() throws Exception {
    for (String executor : new String[] {"PipelineExecutor", "WorkflowExecutor"}) {
      assertFalse(needed(executor, "<group_size>1</group_size>"), executor);
      assertTrue(needed(executor, "<group_size>100</group_size>"), executor);
      assertTrue(needed(executor, "<group_size/><group_field>id</group_field>"), executor);
      assertTrue(needed(executor, "<group_size/><group_time>1000</group_time>"), executor);
      Variables variables = new Variables();
      variables.setVariable("SIZE", "1");
      assertFalse(needed(executor, "<group_size>${SIZE}</group_size>", variables), executor);
    }
    assertTrue(
        needed("PipelineExecutor", "<group_size/>"),
        "without a group the pipeline runs once with all rows");
    assertFalse(
        needed("WorkflowExecutor", "<group_size/>"),
        "without a group the workflow runs once per row");
  }

  @Test
  void jsonOutputBlocksOfRows() throws Exception {
    assertFalse(needed("JsonOutput", "<operation_type>writetofile</operation_type>"));
    assertTrue(
        needed(
            "JsonOutput",
            "<operation_type>outputvalue</operation_type><nrRowsInBloc>0</nrRowsInBloc>"),
        "one block of all rows");
    assertTrue(
        needed(
            "JsonOutput", "<operation_type>both</operation_type><nrRowsInBloc>100</nrRowsInBloc>"));
    assertFalse(
        needed(
            "JsonOutput",
            "<operation_type>outputvalue</operation_type><nrRowsInBloc>1</nrRowsInBloc>"),
        "a block per row");
  }

  @Test
  void enhancedJsonOutputGroupsRows() throws Exception {
    assertFalse(
        needed("EnhancedJsonOutput", "<operation_type>writetofile</operation_type>"),
        "every row an item of the file");
    assertTrue(
        needed(
            "EnhancedJsonOutput",
            "<operation_type>writetofile</operation_type>"
                + "<key_fields><key_field><key_field_name>id</key_field_name></key_field></key_fields>"));
    assertTrue(needed("EnhancedJsonOutput", "<operation_type>outputvalue</operation_type>"));
    assertTrue(
        needed(
            "EnhancedJsonOutput",
            "<operation_type>writetofile</operation_type>"
                + "<use_single_item_per_group>Y</use_single_item_per_group>"));
  }

  @Test
  void writersOfOneFileUnlessTheNameHoldsTheCopy() throws Exception {
    assertTrue(needed("CubeOutput", "<file><include_transform_nr>N</include_transform_nr></file>"));
    assertFalse(
        needed("CubeOutput", "<file><include_transform_nr>Y</include_transform_nr></file>"));
    assertTrue(
        needed("CubeOutput", "<include_transform_nr>Y</include_transform_nr>"),
        "the option is kept in the file element");
    assertTrue(needed("AdvancedXMLOutput", "<file><split>N</split></file>"));
    assertFalse(needed("AdvancedXMLOutput", "<file><split>Y</split></file>"));
    for (String pluginId :
        new String[] {
          "AccessOutput", "VCardOutput", "DataSetOutput", "Neo4jImport", "SurefireReportOutput"
        }) {
      assertTrue(needed(pluginId, ""), pluginId);
    }
  }

  @Test
  void rowFlattenerAndStreamStructureSeeAllRows() throws Exception {
    assertTrue(needed("Flattener", ""));
    assertTrue(needed("Flatterner", ""), "the plugin id of older pipelines");
    assertTrue(needed("TransformMetaStructure", ""));
  }

  @Test
  void blockingTransformPassingOnlyTheLastRowSeesAllRows() throws Exception {
    assertTrue(needed("BlockingTransform", "<pass_all_rows>N</pass_all_rows>"));
    assertTrue(needed("BlockingTransform", ""), "only the last row by default");
    assertFalse(needed("BlockingTransform", "<pass_all_rows>Y</pass_all_rows>"));
  }

  @Test
  void closureGeneratorXmlJoinAndMergesOfSortedInputsSeeAllRows() throws Exception {
    assertTrue(needed("ClosureGenerator", ""));
    assertTrue(needed("XMLJoin", ""));
    assertTrue(needed("MergeRows", ""));
    assertTrue(needed("MultiwayMergeJoin", ""));
  }

  @Test
  void textChunkerNumbersDocumentsWithoutADocumentIdField() throws Exception {
    assertTrue(needed("TextChunker", "<sourceDocumentIdField/>"));
    assertFalse(needed("TextChunker", "<sourceDocumentIdField>doc_id</sourceDocumentIdField>"));
  }

  @Test
  void snowflakeIdsComeFromOneGenerator() throws Exception {
    assertTrue(needed("SnowflakeId", ""));
  }

  @Test
  void rowByRowTransformsKeepTheirPartitions() throws Exception {
    assertFalse(needed("Calculator", ""));
    assertFalse(needed("TextFileOutput", ""));
  }

  private TransformMeta mapping(String expectedPluginId, String childTransforms) throws Exception {
    return mapping(expectedPluginId, childTransforms, new SimpleMappingMeta(), "SimpleMapping");
  }

  private TransformMeta mapping(
      String expectedPluginId,
      String childTransforms,
      TransformWithMappingMeta<?, ?> meta,
      String pluginId)
      throws Exception {
    Path child = folder.resolve("child.hpl");
    Files.writeString(
        child,
        "<pipeline><info><name>child</name></info><order/>" + childTransforms + "</pipeline>",
        StandardCharsets.UTF_8);
    // The child pipeline loads, with its transform: a child that doesn't load gets all rows too
    PipelineMeta loaded =
        new PipelineMeta(child.toString(), new MemoryMetadataProvider(), new Variables());
    assertEquals(1, loaded.nrTransforms());
    assertEquals(expectedPluginId, loaded.getTransform(0).getTransformPluginId());
    meta.setFilename(child.toString());
    TransformMeta transformMeta = new TransformMeta("mapping", meta);
    transformMeta.setTransformPluginId(pluginId);
    PipelineMeta parent = new PipelineMeta();
    parent.setMetadataProvider(new MemoryMetadataProvider());
    parent.addTransform(transformMeta);
    return transformMeta;
  }

  private static String transform(String name, String type, String settings) {
    return "<transform><name>"
        + name
        + "</name><type>"
        + type
        + "</type>"
        + settings
        + "<GUI><xloc>0</xloc><yloc>0</yloc></GUI></transform>";
  }

  @Test
  void aMappingNeedsItWhenItsChildPipelineDoes() throws Exception {
    assertFalse(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping("Dummy", transform("rows", "Dummy", "")), new Variables()),
        "a child pipeline that works row by row");
    assertTrue(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping("MemoryGroupBy", transform("count", "MemoryGroupBy", "")), new Variables()),
        "a child pipeline that groups all rows");
    assertTrue(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping("AnalyticQuery", transform("previous", "AnalyticQuery", "")), new Variables()),
        "a child pipeline with a transform that needs one stream itself");
  }

  @Test
  void aMultiMappingNeedsItWhenItsChildPipelineDoes() throws Exception {
    assertFalse(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping(
                "Dummy", transform("rows", "Dummy", ""), new MultiMappingMeta(), "MultiMapping"),
            new Variables()),
        "a child pipeline that works row by row");
    assertTrue(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping(
                "MemoryGroupBy",
                transform("count", "MemoryGroupBy", ""),
                new MultiMappingMeta(),
                "MultiMapping"),
            new Variables()),
        "a child pipeline that groups all rows");
  }

  @Test
  void aMappingNeedsItForAnAddSequenceCounterInItsChildPipeline() throws Exception {
    assertTrue(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping(
                "Sequence",
                transform(
                    "seq",
                    "Sequence",
                    "<valuename>id</valuename><use_database>N</use_database>"
                        + "<use_counter>Y</use_counter><start_at>1</start_at>"
                        + "<increment_by>1</increment_by>")),
            new Variables()),
        "Hop's counter in the child pipeline counts per partition");
    assertFalse(
        SparkGenericTransformHandler.needsOneOrderedStream(
            mapping(
                "Sequence",
                transform(
                    "seq",
                    "Sequence",
                    "<valuename>id</valuename><use_database>Y</use_database>"
                        + "<seqname>id_seq</seqname><use_counter>N</use_counter>")),
            new Variables()),
        "the database hands out the values of a database sequence");
  }

  @Test
  void aMappingWhoseChildPipelineCantBeLoadedGetsAllRows() throws Exception {
    SimpleMappingMeta meta = new SimpleMappingMeta();
    meta.setFilename(folder.resolve("missing.hpl").toString());
    TransformMeta transformMeta = new TransformMeta("mapping", meta);
    transformMeta.setTransformPluginId("SimpleMapping");
    new PipelineMeta().addTransform(transformMeta);
    assertTrue(SparkGenericTransformHandler.needsOneOrderedStream(transformMeta, new Variables()));
  }
}
