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
import java.util.UUID;
import java.util.function.Function;

/**
 * The proposals a server keeps, in memory: each until it expires, and no more than {@link
 * #MAX_PROPOSALS}; the oldest goes first. Nothing is kept once the server stops.
 */
public final class McpProposals {
  public static final int MAX_PROPOSALS = 100;
  public static final Duration DEFAULT_EXPIRY = Duration.ofMinutes(60);

  private final Duration expiry;
  private final Clock clock;
  private final Map<String, McpProposal> proposals = new LinkedHashMap<>();

  public McpProposals(Duration expiry) {
    this(expiry, Clock.systemUTC());
  }

  McpProposals(Duration expiry, Clock clock) {
    this.expiry =
        expiry == null || expiry.isNegative() || expiry.isZero() ? DEFAULT_EXPIRY : expiry;
    this.clock = clock;
  }

  /**
   * Keep a new proposal.
   *
   * @param factory makes the proposal from its id, the time it is made and the time it expires
   */
  public synchronized McpProposal add(Function<Stamp, McpProposal> factory) {
    Instant now = clock.instant();
    forgetExpired(now);
    while (proposals.size() >= MAX_PROPOSALS) {
      Iterator<String> oldest = proposals.keySet().iterator();
      oldest.next();
      oldest.remove();
    }
    McpProposal proposal =
        factory.apply(new Stamp(UUID.randomUUID().toString(), now, now.plus(expiry)));
    proposals.put(proposal.id(), proposal);
    return proposal;
  }

  /** The proposal with this id, or null when there is none or it expired. */
  public synchronized McpProposal get(String id) {
    forgetExpired(clock.instant());
    return proposals.get(id);
  }

  /** The proposals that have not expired, oldest first. */
  public synchronized List<McpProposal> list() {
    forgetExpired(clock.instant());
    return new ArrayList<>(proposals.values());
  }

  private void forgetExpired(Instant now) {
    proposals.values().removeIf(proposal -> !proposal.expires().isAfter(now));
  }

  /** The id and times of a new proposal. */
  public record Stamp(String id, Instant created, Instant expires) {}
}
