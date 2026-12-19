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
package org.apache.hop.pipeline.transforms.cassandrasstableoutput.writer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.commons.lang3.SystemUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.TestUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Writes real SSTables, without mocks, to check the version Cassandra clusters can load. */
class Cql3SSTableWriterFormatTest {
  @TempDir Path tempDir;

  @BeforeAll
  static void setUp() throws HopException {
    assumeFalse(SystemUtils.IS_OS_WINDOWS);
    TestUtil.registerTestPluginTypes();
  }

  @Test
  void testWritesSSTablesThatCassandra4CanLoad() throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    Path folder = Files.createDirectories(tempDir.resolve("hop").resolve("customers"));

    Cql3SSTableWriter writer = new Cql3SSTableWriter();
    writer.setRowMeta(rowMeta);
    writer.setDirectory(folder.toString());
    writer.setKeyspace("hop");
    writer.setTable("customers");
    writer.setPrimaryKey("id");
    writer.init();
    writer.processRow(Map.of("id", 1L, "name", "alice"));
    writer.processRow(Map.of("id", 2L, "name", "bob"));
    writer.close();

    List<String> dataFiles;
    try (Stream<Path> files = Files.list(folder)) {
      dataFiles =
          files.map(p -> p.getFileName().toString()).filter(n -> n.endsWith("-Data.db")).toList();
    }
    assertEquals(1, dataFiles.size(), dataFiles.toString());
    assertTrue(
        dataFiles.get(0).startsWith(Cql3SSTableWriter.SSTABLE_VERSION + "-"), dataFiles.get(0));
  }
}
