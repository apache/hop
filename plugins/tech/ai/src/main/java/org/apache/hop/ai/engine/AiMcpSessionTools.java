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

package org.apache.hop.ai.engine;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.hop.ai.metadata.McpServerConnection;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;

/**
 * The MCP tools of each AI Assistant session, kept open between its questions: a server started
 * through npx, uvx or a JVM then starts once, and keeps its own state for the session. They are
 * closed when the session is closed, when Hop GUI exits, or after {@link #IDLE} without a question.
 * When the session's connections change, the next question opens them again.
 */
public final class AiMcpSessionTools {

  /** How long open tools wait for the next question of their session. */
  static final Duration IDLE = Duration.ofMinutes(10);

  /** The clock; tests replace it. */
  static LongSupplier clock = System::currentTimeMillis;

  private static final class Entry {
    private final String key;
    private final AiMcpTools tools;
    private long lastUsed;
    private boolean inUse;

    private Entry(String key, AiMcpTools tools) {
      this.key = key;
      this.tools = tools;
    }
  }

  private static final Map<String, Entry> OPEN = new HashMap<>();
  private static ScheduledExecutorService reaper;

  private AiMcpSessionTools() {}

  /**
   * The tools for a question of a session: those already open when the connections are the same and
   * every server still answers, otherwise newly opened ones. Give them back with {@link
   * #release(String, AiMcpTools)} once the question is answered.
   *
   * @param sessionId the session, or null to open tools for this question only
   */
  static AiMcpTools acquire(
      String sessionId,
      List<McpServerConnection> connections,
      IVariables variables,
      ILogChannel log,
      IAiToolCallHandler handler) {
    if (sessionId == null) {
      return AiMcpTools.open(connections, variables, log, handler);
    }
    String key = key(connections, variables);
    Entry reuse = null;
    Entry stale = null;
    synchronized (OPEN) {
      Entry entry = OPEN.get(sessionId);
      if (entry != null && !entry.inUse) {
        if (entry.key.equals(key)) {
          entry.inUse = true;
          reuse = entry;
        } else {
          OPEN.remove(sessionId);
          stale = entry;
        }
      }
    }
    if (stale != null) {
      stale.tools.close();
    }
    if (reuse != null) {
      if (reuse.tools.refresh()) {
        return reuse.tools;
      }
      // A server stopped or dropped the connection: start again.
      synchronized (OPEN) {
        OPEN.remove(sessionId, reuse);
      }
      reuse.tools.close();
    }
    // Opened without holding the lock: approving a server waits for the user.
    AiMcpTools tools = AiMcpTools.open(connections, variables, log, handler);
    Entry opened = new Entry(key, tools);
    opened.inUse = true;
    Entry replaced;
    synchronized (OPEN) {
      replaced = OPEN.put(sessionId, opened);
      startReaper();
    }
    if (replaced != null && replaced.tools != tools) {
      replaced.tools.close();
    }
    return tools;
  }

  /** The question is answered: the tools wait for the session's next question. */
  static void release(String sessionId, AiMcpTools tools) {
    if (sessionId == null) {
      tools.close();
      return;
    }
    synchronized (OPEN) {
      Entry entry = OPEN.get(sessionId);
      if (entry != null && entry.tools == tools) {
        entry.inUse = false;
        entry.lastUsed = clock.getAsLong();
        return;
      }
    }
    // The session was closed in the meantime.
    tools.close();
  }

  /** The session is closed: stop its servers. */
  public static void close(String sessionId) {
    Entry entry;
    synchronized (OPEN) {
      entry = OPEN.get(sessionId);
      if (entry == null || entry.inUse) {
        // A running question gives its tools back, and they are closed then.
        if (entry != null) {
          OPEN.remove(sessionId);
        }
        return;
      }
      OPEN.remove(sessionId);
    }
    entry.tools.close();
  }

  /** Hop GUI exits: stop every server. */
  public static void closeAll() {
    List<Entry> entries;
    synchronized (OPEN) {
      entries = new ArrayList<>(OPEN.values());
      OPEN.clear();
    }
    for (Entry entry : entries) {
      entry.tools.close();
    }
  }

  /** Close the tools that waited longer than {@link #IDLE} for a question. */
  static void closeIdle() {
    long now = clock.getAsLong();
    List<Entry> idle = new ArrayList<>();
    synchronized (OPEN) {
      OPEN.entrySet()
          .removeIf(
              e -> {
                Entry entry = e.getValue();
                if (!entry.inUse && now - entry.lastUsed >= IDLE.toMillis()) {
                  idle.add(entry);
                  return true;
                }
                return false;
              });
    }
    for (Entry entry : idle) {
      entry.tools.close();
    }
  }

  /** The open tools of a session, or null; for tests. */
  static AiMcpTools openTools(String sessionId) {
    synchronized (OPEN) {
      Entry entry = OPEN.get(sessionId);
      return entry == null ? null : entry.tools;
    }
  }

  /** Whether a session has tools open; for tests. */
  static boolean isOpen(String sessionId) {
    synchronized (OPEN) {
      return OPEN.containsKey(sessionId);
    }
  }

  private static void startReaper() {
    if (reaper != null) {
      return;
    }
    reaper =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "hop-ai-mcp-idle");
              thread.setDaemon(true);
              return thread;
            });
    reaper.scheduleWithFixedDelay(AiMcpSessionTools::closeIdle, 1, 1, TimeUnit.MINUTES);
  }

  /**
   * What the open tools depend on: per connection its name, what it runs or calls, its headers,
   * timeout and allowed tools. Header values only go into a hash.
   */
  static String key(List<McpServerConnection> connections, IVariables variables) {
    StringBuilder text = new StringBuilder();
    for (McpServerConnection connection : connections) {
      text.append(Const.NVL(connection.getName(), ""))
          .append('\u0000')
          .append(AiMcpServerApprovals.fingerprint(connection, variables))
          .append('\u0000')
          .append(AiMcpTools.headers(connection, variables))
          .append('\u0000')
          .append(AiMcpTools.timeout(connection, variables).toSeconds())
          .append('\u0000')
          .append(connection.allowedToolNames())
          .append('\n');
    }
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of()
          .formatHex(digest.digest(text.toString().getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
