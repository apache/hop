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

import com.google.common.base.Joiner;
import java.util.Arrays;
import java.util.Map;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.databases.cassandra.util.CassandraUtils;

class Cql3SSTableWriter extends AbstractSSTableWriter {
  /**
   * The SSTable version that is written: "nb", the BIG format of Cassandra 4.0 and 4.1. Cassandra
   * 5.0 reads it, and writes it too in its default storage_compatibility_mode (CASSANDRA_4). The
   * cassandra-all 5.0 writer would otherwise write "oa", which a 4.x cluster cannot load: its
   * sstableloader skips those files without an error.
   */
  static final String SSTABLE_VERSION = "nb";

  private CQLSSTableWriter writer;
  private IRowMeta rowMeta;

  @Override
  public void init() throws Exception {
    // Allow table to be reloaded
    // purgeSchemaInstance();
    writer = getCQLSSTableWriter();
  }

  /*void purgeSchemaInstance() {
      // Since the unload function only cares about the keyspace and table name,
      // the partition key and class don't matter (however, creating the CFMetaData
      // will fail unless something is passed in
      //
      Schema.instance.truncateSchemaKeyspace();

      CFMetaDataElements.
      CFMetaData cfm =
          CFMetaData.Builder.create()
              .withPartitioner(CassandraUtils.getPartitionerClassInstance(getPartitionerClass()))
              .addPartitionKey(getPartitionKey(), UTF8Type.instance)
              .build();
      Schema.instance.unload(cfm);
    }
  */
  CQLSSTableWriter getCQLSSTableWriter() {
    CQLSSTableWriter.Builder builder =
        CQLSSTableWriter.builder().withFormat(new Cassandra4BigFormat());
    // The partitioner of the cassandra.yaml, Murmur3Partitioner when it has none
    IPartitioner partitioner =
        getPartitionerClass() == null
            ? null
            : CassandraUtils.getPartitionerClassInstance(getPartitionerClass());
    if (partitioner != null) {
      builder.withPartitioner(partitioner);
    }
    return builder
        .inDirectory(getDirectory())
        .forTable(buildCreateTableCQLStatement())
        .using(buildInsertCQLStatement())
        .withBufferSizeInMiB(getBufferSize())
        .build();
  }

  @Override
  public void processRow(Map<String, Object> record) throws Exception {
    writer.addRow(record);
  }

  @Override
  public void close() throws Exception {
    if (writer != null) {
      writer.close();
    }
  }

  public void setRowMeta(IRowMeta rowMeta) {
    this.rowMeta = rowMeta;
  }

  String buildCreateTableCQLStatement() {
    StringBuilder tableColumnsSpecification = new StringBuilder();
    for (IValueMeta valueMeta : rowMeta.getValueMetaList()) {
      tableColumnsSpecification
          .append(CassandraUtils.cql3MixedCaseQuote(valueMeta.getName()))
          .append(" ")
          .append(CassandraUtils.getCQLTypeForValueMeta(valueMeta))
          .append(",");
    }

    tableColumnsSpecification
        .append("PRIMARY KEY (\"")
        .append(getPrimaryKey().replace(",", "\",\""))
        .append("\" )");

    return String.format(
        "CREATE TABLE %s.%s (%s);", getKeyspace(), getTable(), tableColumnsSpecification);
  }

  String buildInsertCQLStatement() {
    Joiner columnsJoiner = Joiner.on("\",\"").skipNulls();
    Joiner valuesJoiner = Joiner.on(",").skipNulls();
    String[] columnNames = rowMeta.getFieldNames();
    String[] valuePlaceholders = new String[columnNames.length];
    Arrays.fill(valuePlaceholders, "?");
    return String.format(
        "INSERT INTO %s.%s (\"%s\") VALUES (%s);",
        getKeyspace(),
        getTable(),
        columnsJoiner.join(columnNames),
        valuesJoiner.join(valuePlaceholders));
  }

  /** The BIG SSTable format, written in the version that Cassandra 4.0 and later can load. */
  static final class Cassandra4BigFormat extends BigFormat {
    private Version version;

    Cassandra4BigFormat() {
      super(Map.of());
    }

    @Override
    public synchronized Version getLatestVersion() {
      if (version == null) {
        version = getVersion(SSTABLE_VERSION);
      }
      return version;
    }
  }
}
