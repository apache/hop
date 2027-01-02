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
 * rejected. What undoes an applied one is kept the same way, for as long as a new proposal is.
 * Nothing is kept once the server stops.
 */
public final class McpProposals {
  public static final int MAX_PROPOSALS = 100;
  public static final int MAX_TOTAL = 1000;
  public static final Duration DEFAULT_EXPIRY = Duration.ofMinutes(60);

  private final Duration expiry;
  private final Clock clock;
  private final Map<String, Owned<McpProposal>> proposals = new LinkedHashMap<>();
  private final Map<String, Owned<Applied>> applied = new LinkedHashMap<>();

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
    makeRoom(proposals, owner, now);
    McpProposal proposal =
        factory.apply(new Stamp(UUID.randomUUID().toString(), now, now.plus(expiry)));
    proposals.put(proposal.id(), new Owned<>(owner, proposal.expires(), proposal));
    return proposal;
  }

  /**
   * Forget a proposal that was applied, and keep what undoes it.
   *
   * @param owner who applied it, or null for the one client over STDIO
   * @param proposal the proposal
   * @param before its file as it was, or null when there was none
   * @param hash the SHA-256 of the file as it is now
   * @return until when it can be undone
   */
  synchronized Instant applied(String owner, McpProposal proposal, byte[] before, String hash) {
    Instant now = clock.instant();
    makeRoom(applied, owner, now);
    Instant until = now.plus(expiry);
    applied.put(
        proposal.id(),
        new Owned<>(
            owner,
            until,
            new Applied(
                proposal.id(),
                proposal.type(),
                proposal.metadataType(),
                proposal.path(),
                before,
                hash)));
    proposals.remove(proposal.id());
    return until;
  }

  /**
   * What undoes an applied proposal, or null when there is no applied one with this id, it can't be
   * undone anymore or someone else owns it.
   *
   * @param owner who asks, or null for the one client over STDIO
   */
  synchronized Applied getApplied(String owner, String id) {
    return get(applied, owner, id);
  }

  /** Forget what undoes an applied proposal, once it is undone. */
  synchronized void removeApplied(String id) {
    applied.remove(id);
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
    return get(proposals, owner, id);
  }

  private <T> T get(Map<String, Owned<T>> kept, String owner, String id) {
    forgetExpired(kept, clock.instant());
    Owned<T> owned = kept.get(id);
    return owned == null || !Objects.equals(owner, owned.owner()) ? null : owned.value();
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
    forgetExpired(proposals, clock.instant());
    List<McpProposal> list = new ArrayList<>();
    for (Owned<McpProposal> owned : proposals.values()) {
      if (Objects.equals(owner, owned.owner())) {
        list.add(owned.value());
      }
    }
    return list;
  }

  /** Forget what expired, and the oldest there is when an owner or the server has no room left. */
  private static <T> void makeRoom(Map<String, Owned<T>> kept, String owner, Instant now) {
    forgetExpired(kept, now);
    if (kept.values().stream().filter(o -> Objects.equals(owner, o.owner())).count()
        >= MAX_PROPOSALS) {
      forgetOldest(kept, o -> Objects.equals(owner, o.owner()));
    }
    if (kept.size() >= MAX_TOTAL) {
      forgetOldest(kept, o -> true);
    }
  }

  private static <T> void forgetExpired(Map<String, Owned<T>> kept, Instant now) {
    kept.values().removeIf(owned -> !owned.expires().isAfter(now));
  }

  private static <T> void forgetOldest(Map<String, Owned<T>> kept, Predicate<Owned<T>> which) {
    Iterator<Owned<T>> oldest = kept.values().iterator();
    while (oldest.hasNext()) {
      if (which.test(oldest.next())) {
        oldest.remove();
        return;
      }
    }
  }

  private record Owned<T>(String owner, Instant expires, T value) {}

  /**
   * An applied proposal, as far as undoing it needs.
   *
   * @param id the id of the proposal
   * @param type the type of the proposal, see {@link McpProposal#type()}
   * @param metadataType the metadata type of the proposal, see {@link McpProposal#metadataType()}
   * @param path the file, relative to the project home
   * @param before the file as it was before, or null when there was none
   * @param hash the SHA-256 of the file once the proposal was applied
   */
  @SuppressWarnings("java:S6218") // Never compared
  record Applied(
      String id, String type, String metadataType, String path, byte[] before, String hash) {}

  /** The id and times of a new proposal. */
  public record Stamp(String id, Instant created, Instant expires) {}
}
