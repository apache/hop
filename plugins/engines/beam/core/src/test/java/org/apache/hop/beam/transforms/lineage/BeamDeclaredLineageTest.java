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

package org.apache.hop.beam.transforms.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.transforms.kafka.BeamConsumeMeta;
import org.apache.hop.beam.transforms.kafka.BeamProduceMeta;
import org.apache.hop.beam.transforms.pubsub.BeamPublishMeta;
import org.apache.hop.beam.transforms.pubsub.BeamSubscribeMeta;
import org.apache.hop.beam.transforms.snowflake.BeamSnowflakeInputMeta;
import org.apache.hop.beam.transforms.snowflake.BeamSnowflakeOutputMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.api.IDeclaresLineage.DeclaredDataset;
import org.apache.hop.lineage.api.IDeclaresLineage.DeclaredFile;
import org.apache.hop.lineage.model.DatasetIoOperation;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.pipeline.transforms.bigquery.BeamBQInputMeta;
import org.apache.hop.pipeline.transforms.bigquery.BeamBQOutputMeta;
import org.junit.jupiter.api.Test;

/**
 * The Beam IO transforms declare what they read and write, so a Beam run reports their datasets,
 * named as the platforms' own integrations name them.
 */
class BeamDeclaredLineageTest {

  private static List<IDeclaresLineage.Declaration> declared(IDeclaresLineage meta) {
    IVariables variables = new Variables();
    variables.setVariable("DATA", "/data");
    variables.setVariable("PROJECT", "acme");
    return meta.declaredLineage(variables, new RowMeta());
  }

  @Test
  void fileInputAndOutput() {
    BeamInputMeta input = new BeamInputMeta();
    input.setInputLocation("${DATA}/in/*.csv");
    assertEquals(
        List.of(new DeclaredFile(FileIoOperation.READ, "/data/in/*.csv", null)), declared(input));

    BeamOutputMeta output = new BeamOutputMeta();
    output.setOutputLocation("${DATA}/out");
    output.setFilePrefix("orders");
    output.setFileSuffix(".csv");
    assertEquals(
        List.of(new DeclaredFile(FileIoOperation.WRITE, "/data/out/orders*.csv", null)),
        declared(output),
        "the shards Beam writes");

    assertEquals(List.of(), declared(new BeamInputMeta()), "no location");
  }

  @Test
  void bigQueryTables() {
    BeamBQInputMeta input = new BeamBQInputMeta();
    input.setProjectId("${PROJECT}");
    input.setDatasetId("sales");
    input.setTableId("orders");
    assertEquals(
        List.of(new DeclaredDataset(DatasetIoOperation.READ, "bigquery", "acme.sales.orders")),
        declared(input));
    input.setQuery("SELECT * FROM sales.orders");
    assertEquals(List.of(), declared(input), "a query names its own tables");

    BeamBQOutputMeta output = new BeamBQOutputMeta();
    output.setProjectId("acme");
    output.setDatasetId("sales");
    output.setTableId("totals");
    assertEquals(
        List.of(new DeclaredDataset(DatasetIoOperation.WRITE, "bigquery", "acme.sales.totals")),
        declared(output));
    output.setProjectId("");
    assertEquals(List.of(), declared(output), "the default project isn't known");
  }

  @Test
  void kafkaTopics() {
    BeamConsumeMeta consume = new BeamConsumeMeta();
    consume.setBootstrapServers("broker:9093,other:9093");
    consume.setTopics("orders, returns");
    assertEquals(
        List.of(
            new DeclaredDataset(DatasetIoOperation.READ, "kafka://broker:9093", "orders"),
            new DeclaredDataset(DatasetIoOperation.READ, "kafka://broker:9093", "returns")),
        declared(consume));

    BeamProduceMeta produce = new BeamProduceMeta();
    produce.setBootstrapServers("broker");
    produce.setTopic("totals");
    assertEquals(
        List.of(new DeclaredDataset(DatasetIoOperation.WRITE, "kafka://broker:9092", "totals")),
        declared(produce));
  }

  @Test
  void pubSubTopicsAndSubscriptions() {
    BeamPublishMeta publish = new BeamPublishMeta();
    publish.setTopic("projects/${PROJECT}/topics/orders");
    assertEquals(
        List.of(new DeclaredDataset(DatasetIoOperation.WRITE, "pubsub", "topic:acme:orders")),
        declared(publish));

    BeamSubscribeMeta subscribe = new BeamSubscribeMeta();
    subscribe.setSubscription("");
    subscribe.setTopic("projects/acme/topics/orders");
    assertEquals(
        List.of(new DeclaredDataset(DatasetIoOperation.READ, "pubsub", "topic:acme:orders")),
        declared(subscribe));
    subscribe.setSubscription("projects/acme/subscriptions/orders-hop");
    assertEquals(
        List.of(
            new DeclaredDataset(DatasetIoOperation.READ, "pubsub", "subscription:acme:orders-hop")),
        declared(subscribe),
        "the subscription is what the transform reads");
  }

  @Test
  void snowflakeTables() {
    BeamSnowflakeInputMeta input = new BeamSnowflakeInputMeta();
    input.setServerName("acme-xy.snowflakecomputing.com");
    input.setDatabase("SALES");
    input.setSchema("PUBLIC");
    input.setTableName("ORDERS");
    assertEquals(
        List.of(
            new DeclaredDataset(
                DatasetIoOperation.READ,
                "snowflake://acme-xy.snowflakecomputing.com:443",
                "SALES.PUBLIC.ORDERS")),
        declared(input));
    input.setQuery("SELECT 1");
    assertEquals(List.of(), declared(input), "a query names its own tables");

    BeamSnowflakeOutputMeta output = new BeamSnowflakeOutputMeta();
    output.setServerName("acme-xy.snowflakecomputing.com");
    output.setPort("8443");
    output.setTableName("TOTALS");
    assertEquals(
        List.of(
            new DeclaredDataset(
                DatasetIoOperation.WRITE,
                "snowflake://acme-xy.snowflakecomputing.com:8443",
                "TOTALS")),
        declared(output));
  }
}
