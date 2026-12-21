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

package org.apache.hop.neo4j.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.neo4j.execution.builder.CypherQueryBuilder;
import org.junit.jupiter.api.Test;

/**
 * Reading executions must survive the nodes and the text Neo4j logging stores, see issues #9039 and
 * #9055.
 */
class NeoExecutionInfoLocationReadTest {

  private static Date at(int year, int month, int day, int hour, int minute, int second) {
    return Date.from(
        LocalDateTime.of(year, month, day, hour, minute, second)
            .atZone(ZoneId.systemDefault())
            .toInstant());
  }

  @Test
  void loggingRegistrationDateIsRead() {
    Date registered = at(2026, 10, 7, 16, 8, 52);

    assertEquals(registered, NeoExecutionInfoLocation.toDate("2026/10/07T16:08:52"));
    assertEquals(registered, NeoExecutionInfoLocation.toDate("2026-10-07T16:08:52"));
    assertEquals(registered, NeoExecutionInfoLocation.toDate("2026-10-07 16:08:52"));
    assertEquals(
        registered, NeoExecutionInfoLocation.toDate(LocalDateTime.of(2026, 10, 7, 16, 8, 52)));
    assertEquals(
        Date.from(OffsetDateTime.parse("2026-10-07T14:08:52Z").toInstant()),
        NeoExecutionInfoLocation.toDate("2026-10-07T14:08:52Z"));
  }

  @Test
  void unparsableDateIsEmpty() {
    assertNull(NeoExecutionInfoLocation.toDate(null));
    assertNull(NeoExecutionInfoLocation.toDate(""));
    assertNull(NeoExecutionInfoLocation.toDate("   "));
    assertNull(NeoExecutionInfoLocation.toDate("not a date"));
    assertNull(NeoExecutionInfoLocation.toDate(42));
  }

  @Test
  void sampledDateReportsABadValueOnThatCell() {
    ValueMetaDate when = new ValueMetaDate("when");

    assertEquals(
        at(2026, 10, 7, 16, 8, 52),
        NeoExecutionInfoLocation.extractHopValue(when, "2026/10/07T16:08:52"));
    assertNull(NeoExecutionInfoLocation.extractHopValue(when, ""));
    assertThrows(
        HopRuntimeException.class,
        () -> NeoExecutionInfoLocation.extractHopValue(when, "not a date"));
  }

  @Test
  void oneUnreadableExecutionDoesNotHideTheOthers() {
    Map<String, Object> badDetails = execution("bad-details", "Workflow", null);
    badDetails.put("n.details", "{");

    List<String> ids =
        new NeoExecutionInfoLocation()
                .readableExecutions(
                    List.of(
                        execution("good", "Pipeline", LocalDateTime.of(2026, 10, 7, 16, 8, 52)),
                        execution("bad-type", "PIPELINE", "2026/10/07T16:08:52"),
                        execution("logging", "Pipeline", "2026/10/07T16:08:52"),
                        badDetails,
                        execution("later", "Workflow", "not a date")),
                    IExecutionSelector.ALL)
                .executions()
                .stream()
                .map(listed -> listed.execution().getId())
                .toList();

    assertEquals(List.of("good", "logging", "later"), ids);
  }

  /**
   * Neo4j logging writes an Execution node with the same id. Its node can come back first, and an
   * action node of logging has no execution type: reading it failed with "Name is null", see issue
   * #9055.
   */
  @Test
  void ownExecutionNodeIsReadWhenLoggingNodeComesFirst() {
    Map<String, Object> logging = loggingNode("action-1", null);
    Map<String, Object> own = execution("action-1", "Action", null);

    assertSame(own, NeoExecutionInfoLocation.ownExecutionRecord(List.of(logging, own)));
    assertSame(own, NeoExecutionInfoLocation.ownExecutionRecord(List.of(own, logging)));
  }

  @Test
  void loggingNodeWithoutExecutionTypeIsNoExecution() {
    assertNull(NeoExecutionInfoLocation.ownExecutionRecord(List.of(loggingNode("action-1", null))));
    assertNull(NeoExecutionInfoLocation.ownExecutionRecord(List.of()));
  }

  /** The location's state updates also write the execution type on the logging node. */
  @Test
  void loggingNodeWithExecutionTypeIsStillRead() {
    Map<String, Object> logging = loggingNode("pipeline-1", "Pipeline");

    assertSame(logging, NeoExecutionInfoLocation.ownExecutionRecord(List.of(logging)));
  }

  /** A node as Neo4j logging writes it, read back with the columns of the location. */
  private static Map<String, Object> loggingNode(String id, String executionType) {
    Map<String, Object> record = new HashMap<>();
    record.put("n.id", id);
    record.put("n.name", id);
    record.put("n.type", "ACTION");
    if (executionType != null) {
      record.put("n.executionType", executionType);
    }
    return record;
  }

  /** A row as {@link NeoExecutionInfoLocation} reads it back from a Cypher result. */
  private static Map<String, Object> execution(String id, String type, Object registrationDate) {
    Map<String, Object> record = new HashMap<>();
    record.put("n.id", id);
    record.put("n.executionType", type);
    record.put("n.name", id);
    if (registrationDate != null) {
      record.put("n.registrationDate", registrationDate);
    }
    return record;
  }

  /** The reporter of issue #10126 saw 49 rows for 50 nodes, and no sign of the older ones. */
  @Test
  void skippedExecutionDoesNotHideThatThereAreMore() {
    ExecutionListing listing =
        new NeoExecutionInfoLocation()
            .readableExecutions(
                List.of(
                    execution("good", "Pipeline", null),
                    execution("bad-type", "PIPELINE", null),
                    execution("older", "Pipeline", null)),
                listSelector("", 2));

    assertEquals(1, listing.executions().size());
    assertTrue(listing.more());
  }

  @Test
  void listQuerySearchesNameAndId() {
    CypherQueryBuilder query = NeoExecutionInfoLocation.listQuery(listSelector("Load", 100));

    assertTrue(query.cypher().contains("toLower(n.name) CONTAINS $pNameText"), query.cypher());
    assertTrue(query.cypher().contains("n.id CONTAINS $pIdText"), query.cypher());
    assertTrue(query.cypher().contains("LIMIT 101"), query.cypher());
    assertEquals("load", query.parameters().get("pNameText"));
    assertEquals("Load", query.parameters().get("pIdText"));
  }

  @Test
  void listQueryLeavesAStartDateToTheSelector() {
    CypherQueryBuilder query = NeoExecutionInfoLocation.listQuery(listSelector("2026/11/20", 100));

    assertFalse(query.cypher().contains("CONTAINS"), query.cypher());
  }

  private static DefaultExecutionSelector listSelector(String filterText, int limit) {
    return new DefaultExecutionSelector(
        false, false, false, false, false, false, filterText, LastPeriod.NONE, limit);
  }
}
