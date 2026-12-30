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

package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;

class McpProposalsTest {

  /** A clock that moves only when told to. */
  private static final class TestClock extends Clock {
    private Instant now = Instant.parse("2026-12-18T10:00:00Z");

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }
  }

  private static McpProposal add(McpProposals proposals, String path) {
    return add(proposals, null, path);
  }

  private static McpProposal add(McpProposals proposals, String owner, String path) {
    return proposals.add(
        owner,
        stamp ->
            new McpProposal(
                stamp.id(),
                "pipeline",
                path,
                false,
                null,
                "<pipeline/>",
                "",
                List.of(),
                List.of(),
                stamp.created(),
                stamp.expires()));
  }

  @Test
  void aProposalIsForgottenWhenItExpires() {
    TestClock clock = new TestClock();
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), clock);
    McpProposal proposal = add(proposals, "a.hpl");
    assertEquals(clock.now.plus(Duration.ofMinutes(10)), proposal.expires());

    clock.now = clock.now.plus(Duration.ofMinutes(9));
    assertNotNull(proposals.get(proposal.id()));
    clock.now = clock.now.plus(Duration.ofMinutes(1));
    assertNull(proposals.get(proposal.id()));
    assertEquals(List.of(), proposals.list());
  }

  @Test
  void theOldestGoesFirst() {
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), new TestClock());
    McpProposal first = add(proposals, "0.hpl");
    McpProposal second = add(proposals, "1.hpl");
    for (int i = 2; i <= McpProposals.MAX_PROPOSALS; i++) {
      add(proposals, i + ".hpl");
    }

    assertNull(proposals.get(first.id()));
    assertNotNull(proposals.get(second.id()));
    assertEquals(McpProposals.MAX_PROPOSALS, proposals.list().size());
    assertEquals("1.hpl", proposals.list().get(0).path());
  }

  @Test
  void noExpiryMeansTheDefault() {
    TestClock clock = new TestClock();
    McpProposal proposal = add(new McpProposals(Duration.ZERO, clock), "a.hpl");
    assertEquals(clock.now.plus(McpProposals.DEFAULT_EXPIRY), proposal.expires());
  }

  @Test
  void anOwnerOnlyGetsAndListsItsOwnProposals() {
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), new TestClock());
    McpProposal alice = add(proposals, "alice", "a.hpl");
    McpProposal bob = add(proposals, "bob", "b.hpl");
    McpProposal stdio = add(proposals, "c.hpl");

    assertEquals(List.of(alice), proposals.list("alice"));
    assertEquals(List.of(bob), proposals.list("bob"));
    assertEquals(List.of(stdio), proposals.list());
    assertNotNull(proposals.get("alice", alice.id()));
    assertNull(proposals.get("bob", alice.id()));
    assertNull(proposals.get(alice.id()));
    assertNull(proposals.get("alice", stdio.id()));
  }

  @Test
  void onlyTheOwnerRemovesAProposal() {
    TestClock clock = new TestClock();
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), clock);
    McpProposal alice = add(proposals, "alice", "a.hpl");
    McpProposal expired = add(proposals, "alice", "b.hpl");

    assertNull(proposals.remove("bob", alice.id()));
    assertNull(proposals.remove(null, alice.id()));
    assertEquals(alice, proposals.remove("alice", alice.id()));
    assertNull(proposals.remove("alice", alice.id()));
    assertEquals(List.of(expired), proposals.list("alice"));
    clock.now = clock.now.plus(Duration.ofMinutes(11));
    assertNull(proposals.remove("alice", expired.id()));
  }

  @Test
  void anOwnerAtItsLimitOnlyPushesOutItsOwnProposals() {
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), new TestClock());
    McpProposal bob = add(proposals, "bob", "b.hpl");
    McpProposal first = add(proposals, "alice", "0.hpl");
    for (int i = 1; i <= McpProposals.MAX_PROPOSALS; i++) {
      add(proposals, "alice", i + ".hpl");
    }

    assertNull(proposals.get("alice", first.id()));
    assertEquals(McpProposals.MAX_PROPOSALS, proposals.list("alice").size());
    assertNotNull(proposals.get("bob", bob.id()));
  }

  @Test
  void whatUndoesAnAppliedProposalIsKeptAsAProposalIs() {
    TestClock clock = new TestClock();
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), clock);
    McpProposal first = add(proposals, "alice", "0.hpl");
    McpProposal second = add(proposals, "alice", "1.hpl");
    clock.now = clock.now.plus(Duration.ofMinutes(9));

    Instant until = proposals.applied("alice", first, new byte[] {1}, "hash");
    proposals.applied("alice", second, null, "hash");

    // From when it was applied, not from when it was proposed
    assertEquals(clock.now.plus(Duration.ofMinutes(10)), until);
    assertEquals(List.of(), proposals.list("alice"));
    assertEquals("0.hpl", proposals.getApplied("alice", first.id()).path());
    assertNull(proposals.getApplied("bob", first.id()));
    assertNull(proposals.getApplied(null, first.id()));

    for (int i = 2; i <= McpProposals.MAX_PROPOSALS; i++) {
      proposals.applied("alice", add(proposals, "alice", i + ".hpl"), null, "hash");
    }
    assertNull(proposals.getApplied("alice", first.id()));
    assertNotNull(proposals.getApplied("alice", second.id()));
    clock.now = until;
    assertNull(proposals.getApplied("alice", second.id()));
  }

  @Test
  void theServerKeepsNoMoreThanItsTotal() {
    McpProposals proposals = new McpProposals(Duration.ofMinutes(10), new TestClock());
    McpProposal oldest = add(proposals, "owner-0", "0.hpl");
    for (int i = 1; i <= McpProposals.MAX_TOTAL; i++) {
      add(proposals, "owner-" + i, i + ".hpl");
    }

    assertNull(proposals.get("owner-0", oldest.id()));
    assertEquals(1, proposals.list("owner-1").size());
    assertEquals(1, proposals.list("owner-" + McpProposals.MAX_TOTAL).size());
  }
}
