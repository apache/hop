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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The proposals a server keeps, in memory: each until it expires. Every proposal has an owner, who
 * alone gets and lists it: over HTTP the caller that made it, over STDIO the one client (owner
 * {@code null}). An owner has no more than {@link #MAX_PROPOSALS} and the server no more than
 * {@link #MAX_TOTAL}; the oldest goes first. A proposal is forgotten once it is applied or
 * rejected. Nothing is kept once the server stops.
 */
public final class McpProposals {
  public static final int MAX_PROPOSALS = 100;
  public static final int MAX_TOTAL = 1000;
  public static final Duration DEFAULT_EXPIRY = Duration.ofMinutes(60);

  private final Duration expiry;
  private final Clock clock;
  private final Map<String, Owned> proposals = new LinkedHashMap<>();

  public McpProposals(Duration expiry) {
    this(expiry, Clock.systemUTC());
  }

  McpProposals(Duration expiry, Clock clock) {
    this.expiry =
        expiry == null || expiry.isNegative() || expiry.isZero() ? DEFAULT_EXPIRY : expiry;
    this.clock = clock;
  }

  /** Keep a new proposal of the one client, over STDIO. */
  public McpProposal add(Function<Stamp, McpProposal> factory) {
    return add(null, factory);
  }

  /**
   * Keep a new proposal.
   *
   * @param owner who makes it, or null for the one client over STDIO
   * @param factory makes the proposal from its id, the time it is made and the time it expires
   */
  public synchronized McpProposal add(String owner, Function<Stamp, McpProposal> factory) {
    Instant now = clock.instant();
    forgetExpired(now);
    if (proposals.values().stream().filter(o -> Objects.equals(owner, o.owner())).count()
        >= MAX_PROPOSALS) {
      forgetOldest(o -> Objects.equals(owner, o.owner()));
    }
    if (proposals.size() >= MAX_TOTAL) {
      forgetOldest(o -> true);
    }
    McpProposal proposal =
        factory.apply(new Stamp(UUID.randomUUID().toString(), now, now.plus(expiry)));
    proposals.put(proposal.id(), new Owned(owner, proposal));
    return proposal;
  }

  /** The proposal of the one client with this id, or null. */
  public McpProposal get(String id) {
    return get(null, id);
  }

  /**
   * The proposal with this id, or null when there is none, it expired or someone else owns it.
   *
   * @param owner who asks, or null for the one client over STDIO
   */
  public synchronized McpProposal get(String owner, String id) {
    forgetExpired(clock.instant());
    Owned owned = proposals.get(id);
    return owned == null || !Objects.equals(owner, owned.owner()) ? null : owned.proposal();
  }

  /**
   * Forget a proposal, once it is applied or rejected.
   *
   * @param owner who asks, or null for the one client over STDIO
   * @return the proposal, or null when there is none with this id, it expired or someone else owns
   *     it
   */
  public synchronized McpProposal remove(String owner, String id) {
    McpProposal proposal = get(owner, id);
    if (proposal != null) {
      proposals.remove(id);
    }
    return proposal;
  }

  /** The proposals of the one client. */
  public List<McpProposal> list() {
    return list(null);
  }

  /**
   * The proposals of an owner that have not expired, oldest first.
   *
   * @param owner who asks, or null for the one client over STDIO
   */
  public synchronized List<McpProposal> list(String owner) {
    forgetExpired(clock.instant());
    List<McpProposal> list = new ArrayList<>();
    for (Owned owned : proposals.values()) {
      if (Objects.equals(owner, owned.owner())) {
        list.add(owned.proposal());
      }
    }
    return list;
  }

  private void forgetExpired(Instant now) {
    proposals.values().removeIf(owned -> !owned.proposal().expires().isAfter(now));
  }

  private void forgetOldest(Predicate<Owned> which) {
    Iterator<Owned> oldest = proposals.values().iterator();
    while (oldest.hasNext()) {
      if (which.test(oldest.next())) {
        oldest.remove();
        return;
      }
    }
  }

  private record Owned(String owner, McpProposal proposal) {}

  /** The id and times of a new proposal. */
  public record Stamp(String id, Instant created, Instant expires) {}
}
