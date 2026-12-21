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

package org.apache.hop.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class DefaultExecutionSelectorTest {

  /** Mimics the Execution Information perspective defaults: only parents, last hour. */
  private static DefaultExecutionSelector selectorWithFilter(String filterText) {
    return new DefaultExecutionSelector(
        true, false, false, false, false, false, filterText, LastPeriod.ONE_HOUR);
  }

  private static Execution execution(String id, String parentId, Date startDate) {
    Execution execution = new Execution();
    execution.setId(id);
    execution.setParentId(parentId);
    execution.setName("test-execution");
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setExecutionStartDate(startDate);
    return execution;
  }

  private static ExecutionState state(String id, String parentId) {
    ExecutionState state = new ExecutionState();
    state.setId(id);
    state.setParentId(parentId);
    state.setExecutionType(ExecutionType.Pipeline);
    state.setStatusDescription("Running");
    return state;
  }

  private static Date daysAgo(int days) {
    return new Date(System.currentTimeMillis() - Duration.ofDays(days).toMillis());
  }

  @Test
  void isSelectingByUuidRecognizesUuid() {
    assertTrue(selectorWithFilter(UUID.randomUUID().toString()).isSelectingByUuid());
  }

  @Test
  void isSelectingByUuidRejectsNonUuidAndBlank() {
    assertFalse(selectorWithFilter("my-pipeline").isSelectingByUuid());
    assertFalse(selectorWithFilter("").isSelectingByUuid());
    assertFalse(selectorWithFilter(null).isSelectingByUuid());
  }

  @Test
  void filterByUuidMatchesExecutionOutsideTimeWindow() {
    // An exact execution-ID match must ignore the time-window filter so an old
    // execution can still be found by its ID.
    String id = UUID.randomUUID().toString();
    assertTrue(selectorWithFilter(id).isSelected(execution(id, null, daysAgo(1))));
  }

  @Test
  void filterByUuidMatchIsCaseInsensitive() {
    String id = UUID.randomUUID().toString();
    DefaultExecutionSelector selector = selectorWithFilter(id.toUpperCase());
    assertTrue(selector.isSelected(execution(id, null, new Date())));
  }

  @Test
  void filterByUuidDoesNotMatchDifferentId() {
    DefaultExecutionSelector selector = selectorWithFilter(UUID.randomUUID().toString());
    assertFalse(selector.isSelected(execution(UUID.randomUUID().toString(), null, new Date())));
  }

  @Test
  void filterByUuidMatchesChildExecutionState() {
    // A child execution has a non-empty parentId; the default "only parents"
    // toggle must not veto an exact UUID match.
    String id = UUID.randomUUID().toString();
    DefaultExecutionSelector selector = selectorWithFilter(id);
    assertTrue(selector.isSelected(state(id, UUID.randomUUID().toString())));
  }

  @Test
  void filterByUuidSelectsNullExecutionState() {
    // The selection is decided by isSelected(Execution); a not-yet-written state
    // must not veto it (and must not throw).
    DefaultExecutionSelector selector = selectorWithFilter(UUID.randomUUID().toString());
    assertTrue(selector.isSelected((ExecutionState) null));
  }

  @Test
  void nullExecutionStateIsSkippedWithoutUuidFilter() {
    // Without a UUID filter a null state must be skipped instead of throwing.
    assertFalse(selectorWithFilter("my-pipeline").isSelected((ExecutionState) null));
  }

  @Test
  void parentToggleStillFiltersChildrenWithoutUuidFilter() {
    DefaultExecutionSelector selector = selectorWithFilter("");
    assertFalse(selector.isSelected(state("x", "some-parent-id")));
    assertTrue(selector.isSelected(state("x", null)));
  }

  @Test
  void timeWindowStillAppliesWithoutUuidFilter() {
    DefaultExecutionSelector selector = selectorWithFilter("");
    assertTrue(selector.isSelected(execution(UUID.randomUUID().toString(), null, new Date())));
    assertFalse(selector.isSelected(execution(UUID.randomUUID().toString(), null, daysAgo(1))));
  }

  @Test
  void nullNameAndIdDoNotThrowAndStillMatchOnOtherFields() {
    Execution execution = new Execution();
    execution.setId(null);
    execution.setName(null);
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setExecutionStartDate(new Date());
    // Free-text match against start date string is still possible; empty name/id must not NPE.
    DefaultExecutionSelector selector = selectorWithFilter("no-such-substring-xyz");
    assertFalse(selector.isSelected(execution));
  }

  @Test
  void nullNameStillMatchesIdSubstring() {
    Execution execution = new Execution();
    execution.setId("abc-pipeline-id");
    execution.setName(null);
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setExecutionStartDate(new Date());
    assertTrue(selectorWithFilter("pipeline-id").isSelected(execution));
  }

  @Test
  void filterTextMatchesTheStartDateAsShown() {
    Execution execution = execution("id", null, localDate(2024, 4, 15, 10, 20));

    assertTrue(anyPeriodWithFilter("2024/04/15 10:20").isSelected(execution));
    assertTrue(anyPeriodWithFilter("04/15").isSelected(execution));
    assertFalse(anyPeriodWithFilter("2024/04/16").isSelected(execution));
  }

  /**
   * Hop Web filters the executions of several sessions at once, each on its own thread. One
   * session's filter must not garble the start dates another session is matching against.
   */
  @Test
  void startDatesMatchWhileOtherThreadsFilterToo() throws Exception {
    int threads = 8;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Callable<Integer>> sessions = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        int day = t + 1;
        int hour = t + 10;
        sessions.add(
            () -> {
              Execution execution = execution("id", null, localDate(2024, 4, day, hour, 30));
              DefaultExecutionSelector selector =
                  anyPeriodWithFilter(String.format("2024/04/%02d %02d:30", day, hour));
              int misses = 0;
              for (int i = 0; i < 5000; i++) {
                if (!selector.isSelected(execution)) {
                  misses++;
                }
              }
              return misses;
            });
      }
      int misses = 0;
      for (Future<Integer> session : pool.invokeAll(sessions)) {
        misses += session.get();
      }
      assertEquals(0, misses, "executions missed because of a garbled start date");
    } finally {
      pool.shutdownNow();
    }
  }

  private static DefaultExecutionSelector anyPeriodWithFilter(String filterText) {
    return new DefaultExecutionSelector(
        false, false, false, false, false, false, filterText, LastPeriod.NONE);
  }

  private static Date localDate(int year, int month, int day, int hour, int minute) {
    return Date.from(
        LocalDateTime.of(year, month, day, hour, minute)
            .atZone(ZoneId.systemDefault())
            .toInstant());
  }

  @Test
  void listStopsAtTheLimitAndReportsMore() throws Exception {
    IExecutionInfoLocation location = locationWith(5);

    ExecutionListing page = DefaultExecutionSelector.listNewestExecutions(location, limited(3, ""));
    assertEquals(List.of("run-0", "run-1", "run-2"), ids(page));
    assertTrue(page.more());

    ExecutionListing all = DefaultExecutionSelector.listNewestExecutions(location, limited(5, ""));
    assertEquals(5, all.executions().size());
    assertFalse(all.more());
  }

  /** The filters run after reading here: nothing was found yet, but older runs were not read. */
  @Test
  void listWithoutMatchesReportsMoreWhenOlderRunsWereNotRead() throws Exception {
    IExecutionInfoLocation location = locationWith(25);

    ExecutionListing page =
        DefaultExecutionSelector.listNewestExecutions(location, limited(2, "run-24"));
    assertTrue(page.executions().isEmpty());
    assertTrue(page.more());

    ExecutionListing next =
        DefaultExecutionSelector.listNewestExecutions(location, limited(3, "run-24"));
    assertEquals(List.of("run-24"), ids(next));
    assertFalse(next.more());
  }

  @Test
  void limitFallsBackToTheDefault() {
    assertEquals(IExecutionSelector.DEFAULT_LIMIT, anyPeriodWithFilter("").limit());
    assertEquals(IExecutionSelector.DEFAULT_LIMIT, limited(0, "").limit());
    assertEquals(IExecutionSelector.DEFAULT_LIMIT, IExecutionSelector.ALL.limit());
  }

  @Test
  void onlyDigitsAndDateSeparatorsCanMatchTheStartDate() {
    assertTrue(DefaultExecutionSelector.canMatchStartDate("2026/11"));
    assertTrue(DefaultExecutionSelector.canMatchStartDate("20 14:14"));
    assertFalse(DefaultExecutionSelector.canMatchStartDate("load 2026"));
    assertFalse(DefaultExecutionSelector.canMatchStartDate(""));
    assertFalse(DefaultExecutionSelector.canMatchStartDate(null));
  }

  private static DefaultExecutionSelector limited(int limit, String filterText) {
    return new DefaultExecutionSelector(
        false, false, false, false, false, false, filterText, LastPeriod.NONE, limit);
  }

  private static List<String> ids(ExecutionListing listing) {
    return listing.executions().stream().map(listed -> listed.execution().getId()).toList();
  }

  /** A location with executions run-0 (the newest) and up. */
  private static IExecutionInfoLocation locationWith(int count) throws Exception {
    IExecutionInfoLocation location = mock(IExecutionInfoLocation.class);
    when(location.getExecutionIds(anyBoolean(), anyInt()))
        .thenAnswer(
            call ->
                IntStream.range(0, Math.min(count, call.<Integer>getArgument(1)))
                    .mapToObj(i -> "run-" + i)
                    .toList());
    when(location.getExecution(anyString()))
        .thenAnswer(call -> execution(call.getArgument(0), null, new Date()));
    when(location.getExecutionState(anyString()))
        .thenAnswer(call -> state(call.getArgument(0), null));
    return location;
  }

  @Test
  void searchWordsAreLowerCaseWords() {
    assertEquals(List.of("old_load", "me"), DefaultExecutionSelector.searchWords("Old_Load-Me"));
    assertEquals(List.of("it", "s", "100"), DefaultExecutionSelector.searchWords("it's 100%"));
  }

  @Test
  void searchWordsAreEmptyWhenTheTextIsLeftToTheSelector() {
    for (String text : new String[] {null, "", "2026/11/20", "caf\u00e9", "---"}) {
      assertTrue(DefaultExecutionSelector.searchWords(text).isEmpty(), text);
    }
  }
}
