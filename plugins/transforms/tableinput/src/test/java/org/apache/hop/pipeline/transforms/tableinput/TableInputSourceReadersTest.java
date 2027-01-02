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
package org.apache.hop.pipeline.transforms.tableinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.UUID;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.transform.SourceReaders;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** How many readers a distributed engine may start for a Table input without input. */
class TableInputSourceReadersTest {

  private static final String PER_COPY =
      "SELECT 1 AS ID WHERE MOD(1, 4) = ${Internal.Transform.CopyNr}";

  private final Variables variables = new Variables();

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
  }

  private static TableInputMeta query(String sql) {
    TableInputMeta meta = new TableInputMeta();
    meta.setConnection("h2");
    meta.setSql(sql);
    meta.setVariableReplacementActive(true);
    return meta;
  }

  private static TableInputMeta ranges(String partitions) {
    TableInputMeta meta = query("SELECT * FROM T");
    meta.setJdbcPartitionColumn("ID");
    meta.setJdbcLowerBound("0");
    meta.setJdbcUpperBound("1000");
    meta.setJdbcNumPartitions(partitions);
    return meta;
  }

  @Test
  void theSameQueryInEveryCopyIsReadOnce() throws Exception {
    assertEquals(1, query("SELECT * FROM T").getSourceReaders(variables, 4));
  }

  @Test
  void aQueryPerCopyGetsAReaderPerCopy() throws Exception {
    assertEquals(4, query(PER_COPY).getSourceReaders(variables, 4));
    assertEquals(1, query(PER_COPY).getSourceReaders(variables, 1));
  }

  @Test
  void theCopyNumberCanComeFromAnotherVariable() throws Exception {
    variables.setVariable("SLICE", "MOD(ID, 4) = ${Internal.Transform.CopyNr}");
    assertEquals(4, query("SELECT * FROM T WHERE ${SLICE}").getSourceReaders(variables, 4));
  }

  @Test
  void withoutVariablesInTheQueryTheCopyNumberIsText() throws Exception {
    TableInputMeta meta = query(PER_COPY);
    meta.setVariableReplacementActive(false);
    assertEquals(1, meta.getSourceReaders(variables, 4));
  }

  @Test
  void aConnectionPerPartitionGetsAReaderPerPartition() throws Exception {
    TableInputMeta meta = query("SELECT * FROM T");
    meta.setConnection("shard-${Internal.Transform.Partition.ID}");
    assertEquals(3, meta.getSourceReaders(variables, 3));
  }

  @Test
  void theJdbcPartitionsDecideWhateverTheCopies() throws Exception {
    variables.setVariable("PARTITIONS", "8");
    assertEquals(8, ranges("${PARTITIONS}").getSourceReaders(variables, 1));
    assertEquals(8, ranges("8").getSourceReaders(variables, 16));
  }

  @Test
  void aRowLimitOverJdbcPartitionsTakesOneReader() throws Exception {
    TableInputMeta meta = ranges("8");
    meta.setRowLimit("10");
    assertEquals(1, meta.getSourceReaders(variables, 1));
    meta.setRowLimit("0");
    assertEquals(8, meta.getSourceReaders(variables, 1));
  }

  @Test
  void theReadersKnowTheirPartition() throws Exception {
    PartitionSchema schema = new PartitionSchema();
    schema.setDynamicallyDefined(false);
    schema.setPartitionIDs(List.of("north", "south"));
    TransformPartitioningMeta partitioning = new TransformPartitioningMeta();
    partitioning.setMethodType(TransformPartitioningMeta.PARTITIONING_METHOD_SPECIAL);
    partitioning.setPartitionSchema(schema);

    TransformMeta perPartition =
        new TransformMeta(
            "in", query("SELECT * FROM T WHERE R = '${Internal.Transform.Partition.ID}'"));
    perPartition.setTransformPartitioningMeta(partitioning);
    SourceReaders readers = SourceReaders.of(perPartition, variables);
    assertEquals(2, readers.count());
    assertEquals("south", readers.reader(1).partitionId());

    TransformMeta sameQuery = new TransformMeta("in", query("SELECT * FROM T"));
    sameQuery.setTransformPartitioningMeta(partitioning);
    assertFalse(SourceReaders.of(sameQuery, variables).isAssigned());
  }

  /** The copies string of the Beam engines can hold flags instead of a number. */
  @Test
  void flagsInTheCopiesCountAsOneCopy() throws Exception {
    TransformMeta flagged = new TransformMeta("in", ranges("4"));
    flagged.setCopiesString("BATCH");
    assertEquals(4, SourceReaders.of(flagged, variables).count());
    assertTrue(SourceReaders.of(flagged, variables).isAssigned());
  }

  @Test
  void theFieldsOfAQueryPerCopyAreKnownBeforeTheRun() throws Exception {
    MemoryMetadataProvider provider = new MemoryMetadataProvider();
    provider
        .getSerializer(DatabaseMeta.class)
        .save(
            new DatabaseMeta(
                "h2",
                "H2",
                "Native",
                "",
                "mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1",
                "",
                "",
                ""));
    IRowMeta fields = new RowMeta();
    query(PER_COPY).getFields(fields, "in", null, null, variables, provider);
    assertEquals(1, fields.size());
    assertEquals("ID", fields.getValueMeta(0).getName());
  }
}
