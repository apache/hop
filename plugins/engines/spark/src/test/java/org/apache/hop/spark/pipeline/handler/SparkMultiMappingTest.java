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

package org.apache.hop.spark.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfsNamespaces;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.multimapping.MultiMappingInputDefinition;
import org.apache.hop.pipeline.transforms.multimapping.MultiMappingMeta;
import org.apache.hop.pipeline.transforms.multimapping.MultiMappingOutputDefinition;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Node;

/** Multi mapping names transforms of the parent pipeline, which a partition doesn't have. */
class SparkMultiMappingTest {

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  private static MultiMappingInputDefinition input(String from, String to, boolean main) {
    MultiMappingInputDefinition definition = new MultiMappingInputDefinition(from, to);
    definition.setMainDataPath(main);
    return definition;
  }

  private static MultiMappingOutputDefinition output(String from, String to, boolean main) {
    MultiMappingOutputDefinition definition = new MultiMappingOutputDefinition(from, to);
    definition.setMainDataPath(main);
    return definition;
  }

  private static TransformMeta mapping(MultiMappingMeta meta) {
    TransformMeta transformMeta = new TransformMeta("mapping", meta);
    transformMeta.setTransformPluginId(SparkMultiMapping.PLUGIN_ID);
    return transformMeta;
  }

  private static List<Node> mappings(String xml, String group) throws HopException {
    Node transform = XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG);
    Node mappings = XmlHandler.getSubNode(transform, "mappings");
    return XmlHandler.getNodes(XmlHandler.getSubNode(mappings, group), "mapping");
  }

  @Test
  void theMainInputAndTheOutputsLoseTheirNamesInfoInputsKeepThem() throws Exception {
    MultiMappingMeta meta = new MultiMappingMeta();
    meta.getInputMappings().add(input("orders", "main-in", true));
    meta.getInputMappings().add(input("customers", "info-in", false));
    meta.getOutputMappings().add(output("out-a", "target-a", false));
    meta.getOutputMappings().add(output("out-b", "", true));

    String xml = SparkMultiMapping.transformXml(mapping(meta));

    List<Node> inputs = mappings(xml, "input");
    assertEquals(2, inputs.size());
    assertNull(XmlHandler.getTagValue(inputs.get(0), "input_transform"));
    assertEquals("main-in", XmlHandler.getTagValue(inputs.get(0), "output_transform"));
    assertEquals("customers", XmlHandler.getTagValue(inputs.get(1), "input_transform"));
    List<Node> outputs = mappings(xml, "output");
    assertEquals("out-a", XmlHandler.getTagValue(outputs.get(0), "input_transform"));
    assertNull(XmlHandler.getTagValue(outputs.get(0), "output_transform"));

    // The partition's Multi mapping reads it back: main input and outputs without names
    MultiMappingMeta read = new MultiMappingMeta();
    read.loadXml(XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG), null);
    assertTrue(read.getInputMappings().get(0).isMainDataPath());
    assertTrue(Utils.isEmpty(read.getInputMappings().get(0).getInputTransformName()));
    assertEquals("customers", read.getInputMappings().get(1).getInputTransformName());
    assertTrue(Utils.isEmpty(read.getOutputMappings().get(0).getOutputTransformName()));
  }

  @Test
  void otherTransformsKeepTheirXml() throws Exception {
    TransformMeta dummy = new TransformMeta("dummy", new DummyMeta());
    dummy.setTransformPluginId("Dummy");
    String expected =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + dummy.getTransform().getXml()
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    assertEquals(expected, SparkMultiMapping.transformXml(dummy));
  }

  private static TransformMeta dummy(PipelineMeta pipelineMeta, String name) {
    TransformMeta transformMeta = new TransformMeta(name, new DummyMeta());
    transformMeta.setTransformPluginId("Dummy");
    pipelineMeta.addTransform(transformMeta);
    return transformMeta;
  }

  @Test
  void twoMainInputsAreRefused() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta a = dummy(pipelineMeta, "a");
    TransformMeta b = dummy(pipelineMeta, "b");
    TransformMeta mapping = mapping(new MultiMappingMeta());
    pipelineMeta.addTransform(mapping);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(a, mapping));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(b, mapping));

    assertNotNull(SparkMultiMapping.refusal(pipelineMeta, mapping));
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                new HopPipelineMetaToSparkConverter(
                        new Variables(),
                        pipelineMeta,
                        new MemoryMetadataProvider(),
                        "spark",
                        new SparkPipelineRunConfiguration())
                    .validatePipeline());
    assertTrue(e.getMessage().contains("one main input"), e.getMessage());
  }

  @Test
  void aNamedOutputWithSeveralNextTransformsIsRefused() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta source = dummy(pipelineMeta, "source");
    MultiMappingMeta meta = new MultiMappingMeta();
    meta.getOutputMappings().add(output("out-a", "a", false));
    TransformMeta mapping = mapping(meta);
    pipelineMeta.addTransform(mapping);
    TransformMeta a = dummy(pipelineMeta, "a");
    TransformMeta b = dummy(pipelineMeta, "b");
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, mapping));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(mapping, a));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(mapping, b));

    assertNotNull(SparkMultiMapping.refusal(pipelineMeta, mapping));

    // One next transform plus an error hop: the output can only go to that one transform
    pipelineMeta.removePipelineHop(pipelineMeta.findPipelineHop(mapping, b));
    TransformMeta errors = dummy(pipelineMeta, "errors");
    pipelineMeta.addPipelineHop(new PipelineHopMeta(mapping, errors));
    TransformErrorMeta errorMeta = new TransformErrorMeta(mapping, errors);
    errorMeta.setEnabled(true);
    mapping.setTransformErrorMeta(errorMeta);
    assertNull(SparkMultiMapping.refusal(pipelineMeta, mapping));
  }

  @Test
  void unnamedOutputsToSeveralNextTransformsRun() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta source = dummy(pipelineMeta, "source");
    MultiMappingMeta meta = new MultiMappingMeta();
    meta.getInputMappings().add(input("source", "in", true));
    meta.getOutputMappings().add(output("out", "", true));
    TransformMeta mapping = mapping(meta);
    pipelineMeta.addTransform(mapping);
    TransformMeta a = dummy(pipelineMeta, "a");
    TransformMeta b = dummy(pipelineMeta, "b");
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, mapping));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(mapping, a));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(mapping, b));

    assertNull(SparkMultiMapping.refusal(pipelineMeta, mapping));
  }

  private static final String CHILD =
      """
      <pipeline>
        <info><name>child</name><pipeline_type>Normal</pipeline_type></info>
        <order><hop><from>input</from><to>output</to><enabled>Y</enabled></hop></order>
        <transform>
          <name>input</name><type>MappingInput</type><copies>1</copies>
          <fields>
            <field><name>number</name><type>Integer</type><length>-1</length><precision>-1</precision></field>
          </fields>
        </transform>
        <transform><name>output</name><type>MappingOutput</type><copies>1</copies></transform>
      </pipeline>
      """;

  private static String parent(String childFilename, String outputTransform) {
    return """
        <pipeline>
          <info><name>parent</name><pipeline_type>Normal</pipeline_type></info>
          <order>
            <hop><from>source</from><to>mapping</to><enabled>Y</enabled></hop>
            <hop><from>mapping</from><to>named</to><enabled>Y</enabled></hop>
          </order>
          <transform><name>source</name><type>Dummy</type><copies>1</copies></transform>
          <transform>
            <name>mapping</name><type>MultiMapping</type><copies>1</copies>
            <runConfiguration>local</runConfiguration>
            <mappings>
              <input><mapping>
                <input_transform>source</input_transform><output_transform/>
                <connector><parent>id</parent><child>number</child></connector>
                <main_path>Y</main_path><rename_on_output>Y</rename_on_output>
              </mapping></input>
              <output><mapping>
                <input_transform/><output_transform>%s</output_transform>
                <connector><parent>number</parent><child>id</child></connector>
                <main_path>N</main_path><rename_on_output>N</rename_on_output>
              </mapping></output>
              <parameters><inherit_all_vars>Y</inherit_all_vars></parameters>
            </mappings>
            <filename>%s</filename>
          </transform>
          <transform><name>named</name><type>Dummy</type><copies>1</copies></transform>
        </pipeline>
        """
        .formatted(outputTransform, childFilename);
  }

  /**
   * Runs the Multi mapping on n rows on 4 partitions, its output to the transform "named": by that
   * name, or without a name.
   */
  private static Map<String, Dataset<Row>> runMapping(Path folder, String outputTransform, long n)
      throws Exception {
    Path child = folder.resolve("child.hpl");
    Files.writeString(child, CHILD, StandardCharsets.UTF_8);
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    metadataProvider
        .getSerializer(PipelineRunConfiguration.class)
        .save(
            new PipelineRunConfiguration(
                "local",
                "",
                "",
                new ArrayList<>(),
                new LocalPipelineRunConfiguration(),
                "",
                false));
    PipelineMeta pipelineMeta =
        new PipelineMeta(
            XmlHandler.loadXmlString(
                parent(child.toString(), outputTransform), PipelineMeta.XML_TAG),
            metadataProvider);
    // The rows come from Spark: the source only gives their fields
    TransformMeta injector = NativeTransformHarness.injector("source", "id", "Integer");
    pipelineMeta.findTransform("source").setTransform(injector.getTransform());
    pipelineMeta.findTransform("source").setTransformPluginId(injector.getTransformPluginId());
    TransformMeta mapping = pipelineMeta.findTransform("mapping");
    mapping.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    assertNull(SparkMultiMapping.refusal(pipelineMeta, mapping));

    StructType schema = new StructType().add("id", DataTypes.LongType);
    Dataset<Row> input = NativeTransformHarness.rows(schema, n, 4, i -> new Object[] {i});
    List<TransformMeta> previous = pipelineMeta.findPreviousTransforms(mapping, false);
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(new Variables(), previous.get(0), mapping, null);
    LogChannel log = new LogChannel("multi-mapping-test");
    log.setLogLevel(LogLevel.MINIMAL);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    datasets.put("source", input);
    new SparkGenericTransformHandler()
        .handleTransform(
            log,
            new Variables(),
            "spark",
            new SparkPipelineRunConfiguration(),
            metadataProvider,
            NativeTransformHarness.metadataJson(pipelineMeta),
            pipelineMeta,
            mapping,
            datasets,
            NativeTransformHarness.spark(),
            rowMeta,
            previous,
            input);
    return datasets;
  }

  /**
   * The child pipeline writes the rows of a named output from its own threads, while the partition
   * reads them: every row arrives. Spark stops reading a partition after the rows of a limit: the
   * child pipelines are stopped, not waited for. Every partition lets go of the VFS namespace of
   * its pipeline and of the child pipeline.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aNamedOutputGetsEveryRowOfABigInput(@TempDir Path folder) throws Exception {
    long n = 1_000_000L;
    Dataset<Row> named =
        runMapping(folder, "named", n).get(HopSparkUtil.createTargetTupleId("mapping", "named"));
    assertNotNull(named, "the rows of the named output");
    assertEquals(n, named.count(), "rows of the named output");
    assertEquals(n, named.distinct().count(), "distinct rows of the named output");
    assertEquals(5, named.limit(5).collectAsList().size(), "rows of a limit");
    assertEquals(0, HopVfsNamespaces.size(), "VFS namespaces left behind by the partitions");
  }

  /** An output without a name gets every row of the child once. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void anOutputWithoutANameGetsEveryRowOnce(@TempDir Path folder) throws Exception {
    long n = 100_000L;
    Dataset<Row> output = runMapping(folder, "", n).get("mapping");
    assertNotNull(output, "the rows of the output");
    assertEquals(n, output.count(), "rows of the output");
    assertEquals(n, output.distinct().count(), "distinct rows of the output");
    assertEquals(0, HopVfsNamespaces.size(), "VFS namespaces left behind by the partitions");
  }
}
