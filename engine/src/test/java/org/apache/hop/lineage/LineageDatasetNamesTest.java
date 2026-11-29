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

package org.apache.hop.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class LineageDatasetNamesTest {

  @Test
  void aKafkaClusterIsItsFirstBootstrapServer() {
    assertEquals("kafka://kafka:9092", LineageDatasetNames.kafkaNamespace("kafka:9092"));
    assertEquals("kafka://a:9093", LineageDatasetNames.kafkaNamespace(" a:9093 , b:9093"));
    assertEquals(
        "kafka://broker:9093", LineageDatasetNames.kafkaNamespace("SASL_SSL://broker:9093"));
    assertEquals("kafka://broker:9092", LineageDatasetNames.kafkaNamespace("broker"));
    assertNull(LineageDatasetNames.kafkaNamespace(" "));
  }

  @Test
  void aBigQueryTableNeedsItsProject() {
    assertEquals("p.d.t", LineageDatasetNames.bigQueryTable("p", "d", "t"));
    assertNull(LineageDatasetNames.bigQueryTable("", "d", "t"));
    assertNull(LineageDatasetNames.bigQueryTable("p", "d", null));
  }

  @Test
  void pubSubPathsAreNamedAsTheNamingSpecNamesThem() {
    assertEquals("topic:p:orders", LineageDatasetNames.pubSubName("projects/p/topics/orders"));
    assertEquals(
        "subscription:p:orders-sub",
        LineageDatasetNames.pubSubName("projects/p/subscriptions/orders-sub"));
    assertNull(LineageDatasetNames.pubSubName("orders"), "no project");
  }

  @Test
  void snowflakeTablesAreInTheNamespaceOfAConnectionToTheSameServer() {
    assertEquals(
        "snowflake://acme-xy.snowflakecomputing.com:443",
        LineageDatasetNames.snowflakeNamespace("ACME-XY.snowflakecomputing.com", ""));
    assertEquals(
        LineageRelationalIdentity.buildNamespace(
            "SNOWFLAKE", "acme-xy.snowflakecomputing.com", "443", 443),
        LineageDatasetNames.snowflakeNamespace("acme-xy.snowflakecomputing.com", null));
    assertNull(LineageDatasetNames.snowflakeNamespace(null, "443"));
  }
}
