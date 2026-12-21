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

package org.apache.hop.execution.elastic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Date;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.junit.jupiter.api.Test;

class ElasticExecutionInfoLocationProjectIdTest {

  @Test
  void listQueryIsMatchAllWhenProjectIdIsEmpty() {
    String query = ElasticExecutionInfoLocation.listQuery(null, 50, IExecutionSelector.ALL);
    assertTrue(query.contains("match_all"));
    assertFalse(query.contains("projectId"));

    String unlimited = ElasticExecutionInfoLocation.listQuery("", 0, IExecutionSelector.ALL);
    assertTrue(unlimited.contains("match_all"));
    assertFalse(unlimited.contains("\"size\""));
  }

  @Test
  void listQueryFiltersByProjectIdAndKeepsLegacyDocuments() {
    String query = ElasticExecutionInfoLocation.listQuery("sales", 50, IExecutionSelector.ALL);
    assertTrue(query.contains("\"term\""));
    assertTrue(query.contains("\"projectId\": \"sales\""));
    assertTrue(query.contains("must_not"));
    assertTrue(query.contains("exists"));
    assertFalse(query.contains("match_all"));
  }

  @Test
  void listQueryEscapesQuotesInTheProjectId() {
    String query = ElasticExecutionInfoLocation.listQuery("sa\"les", 10, IExecutionSelector.ALL);
    assertTrue(query.contains("sa\\\"les"));
  }

  @Test
  void createIndexDeclaresProjectIdAsKeyword() {
    String body = ElasticExecutionInfoLocation.createIndexBody();
    assertTrue(body.contains("\"projectId\": { \"type\": \"keyword\" }"));
    assertTrue(ElasticExecutionInfoLocation.projectIdMappingBody().contains("keyword"));
  }

  @Test
  void deleteByQueryUsesARangeAndKeepsTheProjectFilter() {
    Date cutoff = new Date(1_700_000_000_000L);
    String body = ElasticExecutionInfoLocation.deleteByQueryBody("sales", cutoff);

    assertTrue(body.contains("\"projectId\": \"sales\""));
    assertTrue(body.contains("execution.executionStartDate"));
    assertTrue(body.contains("\"lt\": " + cutoff.getTime()));
    assertTrue(body.contains("must_not"));
    assertFalse(body.contains("\"size\""));
  }

  @Test
  void deleteByQueryWithoutACutoffMatchesTheProject() {
    String body = ElasticExecutionInfoLocation.deleteByQueryBody("sales", null);
    assertTrue(body.contains("\"projectId\": \"sales\""));
    assertFalse(body.contains("execution.executionStartDate"));

    String all = ElasticExecutionInfoLocation.deleteByQueryBody(null, null);
    assertTrue(all.contains("match_all"));
  }

  @Test
  void alreadyExistsIsOnlyTheElastic400() {
    assertTrue(
        ElasticExecutionInfoLocation.isIndexAlreadyExists(
            400, "{\"error\":{\"type\":\"resource_already_exists_exception\"}}"));
    assertFalse(ElasticExecutionInfoLocation.isIndexAlreadyExists(400, "other"));
    assertFalse(
        ElasticExecutionInfoLocation.isIndexAlreadyExists(
            200, "resource_already_exists_exception"));
  }

  @Test
  void listQueryHasTheSelectorFilters() throws Exception {
    JsonNode query =
        HopJson.newMapper()
            .readTree(
                ElasticExecutionInfoLocation.listQuery(
                    "sales",
                    101,
                    new DefaultExecutionSelector(
                        true, true, false, true, false, true, "Load-Me", LastPeriod.ONE_DAY)));

    assertEquals(101, query.get("size").asInt());
    JsonNode filters = query.at("/query/bool/filter");
    assertEquals(7, filters.size(), filters.toString());
    String text = filters.toString();
    assertTrue(text.contains("\"projectId\":\"sales\""), text);
    assertTrue(text.contains("\"exists\":{\"field\":\"executionState.parentId\"}"), text);
    assertTrue(text.contains("\"executionState.failed\":true"), text);
    assertTrue(text.contains("\"executionState.statusDescription\":\"finished\""), text);
    assertTrue(text.contains("\"execution.executionType\":\"Pipeline\""), text);
    assertTrue(text.contains("\"gte\":"), text);
    assertTrue(text.contains("*load*") && text.contains("*me*"), text);
  }

  @Test
  void listQueryLeavesAmbiguousTextToTheSelector() {
    for (String text : new String[] {"2026/11/20", "caf\u00e9", "---"}) {
      String query =
          ElasticExecutionInfoLocation.listQuery(
              null,
              100,
              new DefaultExecutionSelector(
                  false, false, false, false, false, false, text, LastPeriod.NONE));
      assertFalse(query.contains("wildcard"), query);
    }
  }
}
