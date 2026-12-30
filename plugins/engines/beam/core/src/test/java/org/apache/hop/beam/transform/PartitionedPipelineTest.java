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

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.transform.PartitionRecorderTransform.Seen;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.HashPartitionField;
import org.apache.hop.pipeline.HashPartitioner;
import org.apache.hop.pipeline.IPartitioner;
import org.apache.hop.pipeline.ModPartitioner;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RebalancePartitioner;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A partitioned transform on Beam runs once per partition of its partition schema, on the rows of
 * that partition, with the partition variables set, as the copies of the transform do on the local
 * engine.
 */
class PartitionedPipelineTest extends SingleTransformPipelineTestBase {

  private static final List<String> FOUR = List.of("P1", "P2", "P3", "P4");

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTheTransform() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            PartitionRecorderTransformMeta.class.getName(),
            TransformPluginType.class,
            Transform.class);
    PartitionRecorderTransform.SEEN.clear();
  }

  @Test
  void hashOnFieldsPutsTheRowsOfAKeyInThePartitionOfTheLocalEngine() throws Exception {
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta(HashPartitioner.ID, schema(FOUR));
    ((HashPartitioner) partitioning.getPartitioner())
        .getFields()
        .add(new HashPartitionField("state"));

    List<String> lines = runAndGetOutputLines(pipeline("hash-on-state", partitioning));

    assertEquals(100, lines.size());
    assertOnePartitionPerKeyAsLocally(partitioning, FOUR);
  }

  @Test
  void remainderOfDivisionPutsTheRowsOfAKeyInThePartitionOfTheLocalEngine() throws Exception {
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta("ModPartitioner", schema(FOUR));
    ((ModPartitioner) partitioning.getPartitioner()).setFieldName("state");

    List<String> lines = runAndGetOutputLines(pipeline("mod-on-state", partitioning));

    assertEquals(100, lines.size());
    assertOnePartitionPerKeyAsLocally(partitioning, FOUR);
  }

  @Test
  void rebalanceSpreadsTheRowsOverThePartitions() throws Exception {
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta(RebalancePartitioner.ID, schema(FOUR));

    List<String> lines = runAndGetOutputLines(pipeline("rebalance", partitioning));

    assertEquals(100, lines.size());
    List<Seen> seen = PartitionRecorderTransform.SEEN;
    assertEquals(4, seen.size(), seen.toString());
    assertEquals(Set.of("P1", "P2", "P3", "P4"), ids(seen));
    assertEquals(100, seen.stream().mapToInt(Seen::rows).sum());
    for (Seen partition : seen) {
      // Every worker deals out its rows in turn: no partition falls far behind
      assertTrue(partition.rows() >= 15, seen.toString());
    }
  }

  /** As every copy runs on the local engine, a partition without rows runs and ends too. */
  @Test
  void aPartitionWithoutRowsRunsToo() throws Exception {
    List<String> ids = IntStream.range(0, 200).mapToObj(i -> "P" + i).toList();
    TransformPartitioningMeta partitioning =
        new TransformPartitioningMeta(HashPartitioner.ID, schema(ids));
    ((HashPartitioner) partitioning.getPartitioner())
        .getFields()
        .add(new HashPartitionField("state"));

    runAndGetOutputLines(pipeline("empty-partitions", partitioning));

    List<Seen> seen = PartitionRecorderTransform.SEEN;
    assertEquals(200, seen.size());
    assertEquals(Set.copyOf(ids), ids(seen));
    assertTrue(seen.stream().anyMatch(partition -> partition.rows() == 0), seen.toString());
    assertEquals(100, seen.stream().mapToInt(Seen::rows).sum());
  }

  @Test
  void anotherPartitioningMethodIsRefused() throws Exception {
    PipelineMeta pipelineMeta =
        pipeline("mirrored", new TransformPartitioningMeta("Mirror", schema(FOUR)));

    Exception refused =
        assertThrows(Exception.class, () -> createRunPipeline(variables, pipelineMeta));

    assertTrue(causes(refused).contains("which Beam does not run"), causes(refused));
  }

  /**
   * Four partitions, ids P1 to P4 and numbers 000 to 003, every key in one partition: the partition
   * the local engine's partitioner gives it. The rows of a key come one after the other.
   */
  private static void assertOnePartitionPerKeyAsLocally(
      TransformPartitioningMeta partitioning, List<String> ids) throws Exception {
    List<Seen> seen = PartitionRecorderTransform.SEEN;
    assertEquals(ids.size(), seen.size(), seen.toString());
    assertEquals(100, seen.stream().mapToInt(Seen::rows).sum());

    IPartitioner local = partitioning.getPartitioner();
    IRowMeta stateOnly = new RowMeta();
    stateOnly.addValueMeta(new ValueMetaString("state"));
    Map<String, String> partitionOfState = new HashMap<>();
    for (Seen partition : seen) {
      int nr = Integer.parseInt(partition.partitionNr());
      // The rows of a state one after the other, as a sorted input gives them locally
      assertEquals(partition.states().size(), partition.runs(), partition.toString());
      assertEquals(ids.get(nr), partition.partitionId(), partition.toString());
      for (String state : partition.states()) {
        String earlier = partitionOfState.put(state, partition.partitionId());
        assertEquals(null, earlier, "state " + state + " in two partitions: " + seen);
        assertEquals(
            nr,
            local.getPartition(new Variables(), stateOnly, new Object[] {state}),
            "state " + state);
      }
    }
    assertEquals(
        new TreeSet<>(ids),
        seen.stream().map(Seen::partitionId).collect(Collectors.toCollection(TreeSet::new)));
  }

  private static Set<String> ids(List<Seen> seen) {
    return seen.stream().map(Seen::partitionId).collect(Collectors.toSet());
  }

  private static PartitionSchema schema(List<String> ids) {
    return new PartitionSchema("schema", ids);
  }

  private static String causes(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /** INPUT -> the partitioned recorder -> OUTPUT. */
  private PipelineMeta pipeline(String name, TransformPartitioningMeta partitioning)
      throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(INPUT_CUSTOMERS_FILE);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta("INPUT", inputMeta);
    input.setTransformPluginId("BeamInput");

    TransformMeta middle = new TransformMeta("partitioned", new PartitionRecorderTransformMeta());
    middle.setTransformPluginId(PartitionRecorderTransformMeta.ID);
    middle.setTransformPartitioningMeta(partitioning);

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix(name);
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("OUTPUT", outputMeta);
    output.setTransformPluginId("BeamOutput");

    pipelineMeta.addTransform(input);
    pipelineMeta.addTransform(middle);
    pipelineMeta.addTransform(output);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, middle));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(middle, output));
    return pipelineMeta;
  }
}
