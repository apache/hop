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

package org.apache.hop.core.lifecycle;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LoggingRegistry;

/**
 * Owner-scoped host resource lifecycle registry.
 *
 * <p>Hop hosts (the CLI runner, the GUI, the server, the embedded environment...) own resources
 * whose shutdown must be coordinated with the host's own stop/wait barrier: SDKs, exporters, and
 * flushables that must not outlive the host that acquired them. This registry gives every host an
 * owner identity and lets resources (for example the OpenTelemetry runtime of a plugin) register
 * under one or more owners.
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li>owner-scoped registration and deregistration; closing one owner never touches another
 *       owner's resources (an embedded command in a shared JVM does not close the GUI's SDK)
 *   <li>idempotent close: closing an owner twice (normal exit and shutdown hook) closes every
 *       resource exactly once
 *   <li>no new acquisition after owner shutdown: {@link #register(String, AutoCloseable)} returns
 *       {@code false} once the owner is closed, so late callers can close their resource instead of
 *       leaking it
 *   <li>close callbacks run outside the registry lock, and one failing resource never prevents the
 *       remaining resources from being closed (each failure is logged and isolated)
 *   <li>explicit concurrent behavior: concurrent {@code closeOwner} calls on the same owner are
 *       safe and each resource is closed once; a registration racing a close is either closed or
 *       rejected
 * </ul>
 */
public final class HopLifecycle {

  /** Well-known owner ids used by the hosts. */
  public static final String OWNER_HOP_RUN = "hop-run";

  public static final String OWNER_HOP_GUI = "hop-gui";
  public static final String OWNER_HOP_SERVER = "hop-server";
  public static final String OWNER_WEB_SERVER = "web-server";
  public static final String OWNER_HOP_ENVIRONMENT = "hop-environment";
  public static final String OWNER_HOP_CLIENT_ENVIRONMENT = "hop-client-environment";

  private static final ConcurrentHashMap<String, Owner> OWNERS = new ConcurrentHashMap<>();
  // Logging identities, not worker threads, carry ownership. Weak keys follow the lifetime of
  // the logging registry/objects, without retaining every host generation forever.
  private static final Map<String, Owner> LOGGING_OWNERS =
      Collections.synchronizedMap(new WeakHashMap<>());

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private static volatile Owner environmentOwner;

  private static final ILogChannel LOG = new LogChannel("HopLifecycle");

  private HopLifecycle() {}

  /**
   * Registers a resource under {@link #OWNER_HOP_ENVIRONMENT}. Returns {@code false} when the owner
   * was already closed; the caller must then close the resource itself.
   */
  public static boolean register(AutoCloseable resource) {
    final var owner = environmentOwner;
    return owner == null ? register(OWNER_HOP_ENVIRONMENT, resource) : owner.register(resource);
  }

  /**
   * Registers a resource under the given owner. Returns {@code false} when the owner does not exist
   * or was already closed; the caller must then close the resource itself.
   */
  public static boolean register(String ownerId, AutoCloseable resource) {
    if (ownerId == null || resource == null) {
      return false;
    }
    return OWNERS.computeIfAbsent(ownerId, Owner::new).register(resource);
  }

  /** A new, independent host lifetime. The label is diagnostic, not its identity. */
  public static Owner openOwner(final String label) {
    return new Owner(Objects.requireNonNull(label));
  }

  /** Publishes the environment generation for executions without a dedicated host binding. */
  public static Owner openEnvironmentOwner() {
    final var owner = openOwner(OWNER_HOP_ENVIRONMENT);
    environmentOwner = owner;
    return owner;
  }

  /** The environment generation for embedded executions with no explicit logging owner. */
  public static Owner executionOwner() {
    return environmentOwner;
  }

  /**
   * Attaches a host lifetime to a distinct root logging identity. Descendants inherit through their
   * logging parent, including on pooled workers. Bind before publishing/starting the execution. A
   * binding survives owner close: late work must not acquire from an unrelated environment.
   */
  public static void bindOwner(final ILogChannel log, final Owner owner) {
    bindOwner(Objects.requireNonNull(log).getLogChannelId(), owner);
  }

  /** Attaches ownership to a registered logging object (normally an execution's root parent). */
  public static void bindOwner(final ILoggingObject loggingObject, final Owner owner) {
    bindOwner(Objects.requireNonNull(loggingObject).getLogChannelId(), owner);
  }

  private static void bindOwner(final String channelId, final Owner owner) {
    Objects.requireNonNull(channelId, "The logging identity must be registered before binding");
    final var registered = LoggingRegistry.getInstance().getLoggingObject(channelId);
    // Use the canonical key retained by the logging registry, not a transient equal String.
    LOGGING_OWNERS.put(
        registered == null ? channelId : registered.getLogChannelId(),
        Objects.requireNonNull(owner));
  }

  /** Resolves a channel's host, following the registered logging parent hierarchy. */
  public static Owner executionOwner(final ILogChannel log) {
    return executionOwner(log == null ? null : log.getLogChannelId());
  }

  /** Resolves a channel id's host, or the environment for an unbound identity. */
  public static Owner executionOwner(final String channelId) {
    if (channelId == null) {
      return environmentOwner;
    }
    final var owner = LOGGING_OWNERS.get(channelId);
    return owner != null
        ? owner
        : executionOwner(LoggingRegistry.getInstance().getLoggingObject(channelId));
  }

  /**
   * Resolves the nearest explicit owner, including a closed owner. The live object's parent takes
   * precedence over a registry snapshot, since engines may assign their logging parent after their
   * log channel was created. Malformed cyclic hierarchies are treated as unbound.
   */
  public static Owner executionOwner(final ILoggingObject loggingObject) {
    final var visited = Collections.newSetFromMap(new IdentityHashMap<ILoggingObject, Boolean>());
    var current = loggingObject;
    while (current != null && visited.add(current)) {
      final var channelId = current.getLogChannelId();
      if (channelId != null) {
        final var owner = LOGGING_OWNERS.get(channelId);
        if (owner != null) {
          return owner;
        }
      }
      current = current.getParent();
    }
    return environmentOwner;
  }

  /** Removes a previously registered resource without closing it. */
  public static void deregister(String ownerId, AutoCloseable resource) {
    if (ownerId == null || resource == null) {
      return;
    }
    Owner owner = OWNERS.get(ownerId);
    if (owner != null) {
      owner.deregister(resource);
    }
  }

  /** Whether the owner was closed (never reopens). */
  public static boolean isClosed(String ownerId) {
    Owner owner = ownerId == null ? null : OWNERS.get(ownerId);
    return owner != null && owner.isClosed();
  }

  /**
   * Closes every resource of the owner once. Idempotent; concurrent calls are safe. Each resource
   * is closed outside the registry lock, in registration order, and its failure is logged without
   * preventing the remaining resources from closing.
   */
  public static void closeOwner(String ownerId) {
    if (ownerId == null) {
      return;
    }
    OWNERS.computeIfAbsent(ownerId, Owner::new).close();
  }

  /** Closes every known owner. Idempotent. */
  public static void closeAll() {
    for (String ownerId : Set.copyOf(OWNERS.keySet())) {
      closeOwner(ownerId);
    }
  }

  private static void closeQuietly(AutoCloseable resource) {
    try {
      resource.close();
    } catch (Exception e) {
      // The registry may be used before the central log store exists (tests, early startup);
      // fall back to stderr so the failure is still visible and isolated.
      try {
        LOG.logError("Error closing a lifecycle resource", e);
      } catch (Throwable ignore) {
        System.err.println("Error closing a lifecycle resource: " + e);
      }
    }
  }

  /** Registration and close barrier for one actual host instance. */
  public static final class Owner implements AutoCloseable {
    private final String label;
    private final List<AutoCloseable> resources = new ArrayList<>();
    private boolean closed;

    private Owner(final String label) {
      this.label = label;
    }

    /** Transfers ownership on success; on rejection the resource remains with the caller. */
    public synchronized boolean register(final AutoCloseable resource) {
      if (closed) {
        return false;
      }
      resources.add(Objects.requireNonNull(resource));
      return true;
    }

    public synchronized void deregister(final AutoCloseable resource) {
      resources.remove(resource);
    }

    public synchronized boolean isClosed() {
      return closed;
    }

    @Override
    public void close() {
      final List<AutoCloseable> toClose;
      synchronized (this) {
        if (closed) {
          return;
        }
        closed = true;
        toClose = List.copyOf(resources);
        resources.clear();
      }
      toClose.forEach(HopLifecycle::closeQuietly);
    }

    @Override
    public String toString() {
      return label;
    }
  }
}
