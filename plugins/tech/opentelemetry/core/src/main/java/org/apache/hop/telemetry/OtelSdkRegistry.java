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

package org.apache.hop.telemetry;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.spi.ConfigurationException;
import java.io.Closeable;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import org.apache.hop.core.variables.Variable;
import org.apache.hop.core.variables.VariableInjector;
import org.apache.hop.core.variables.VariableScope;

/**
 * Owner-scoped registry of OpenTelemetry SDK instances.
 *
 * <p>Each effective configuration owns exactly one SDK, created with the plugin's private
 * classloader. GlobalOpenTelemetry is never set. Each acquisition owns an independently idempotent
 * lease; the last release retires the SDK and schedules its shutdown. Registry closure forcibly
 * retires all remaining SDKs, even if callers still hold leases, and prevents further acquisition.
 */
public final class OtelSdkRegistry implements Closeable {

  private static final int MAX_NAMED_DEFINITIONS = 64;
  private static final int MAX_FAILED_CONFIGURATIONS = 64;
  private static final Logger LOG = Logger.getLogger(OtelSdkRegistry.class.getName());
  private static final Pattern DEFINITION_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9 _-]{0,95}");

  record Definition(String kind, String name) {
    Definition {
      if (!"pipeline".equals(kind) && !"workflow".equals(kind)) {
        throw new IllegalArgumentException("Unsupported definition kind");
      }
      if (name != null && !DEFINITION_NAME.matcher(name).matches()) {
        name = null;
      }
    }
  }

  private final Set<Definition> namedDefinitions = new HashSet<>();
  private final ClassLoader serviceClassLoader;
  private final String hopVersion;
  private final long shutdownTimeoutMillis;
  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private final Map<SettingsKey, SdkEntry> entries = new HashMap<>();
  // Definition metadata does not change validation. Cache failures by run overrides, not by
  // pipeline/workflow name. Like the environment, JVM defaults are assumed stable for this cache;
  // a new registry retries them. Bound retention for dynamically resolved run configurations.
  private final LinkedHashSet<Map<String, String>> failedConfigurations = new LinkedHashSet<>();
  private final ExecutorService shutdowns =
      Executors.newThreadPerTaskExecutor(
          Thread.ofVirtual()
              .name("hop-otel-shutdown-", 0)
              .inheritInheritableThreadLocals(false)
              .factory());
  private boolean closed;
  private final AtomicInteger sdkCount = new AtomicInteger();

  public OtelSdkRegistry(final ClassLoader serviceClassLoader) {
    this(serviceClassLoader, null);
  }

  OtelSdkRegistry(final ClassLoader serviceClassLoader, final String hopVersion) {
    this.hopVersion = hopVersion;
    this.serviceClassLoader = Objects.requireNonNull(serviceClassLoader, "serviceClassLoader");
    this.shutdownTimeoutMillis = resolveShutdownTimeoutMillis();
  }

  private static final class Settings {
    @Variable(
        scope = VariableScope.ENGINE,
        value = "10000",
        min = 0,
        fallbackOnInvalid = true,
        description =
            "Maximum number of milliseconds Hop waits for OpenTelemetry SDK shutdown."
                + " Use 0 to skip waiting.")
    private long hopOtelShutdownTimeoutMillis;
  }

  private static long resolveShutdownTimeoutMillis() {
    final var settings = new Settings();
    VariableInjector.inject(settings, null);
    return settings.hopOtelShutdownTimeoutMillis;
  }

  /**
   * Acquires an SDK with explicit, normalized Hop run overrides. Native autoconfiguration owns
   * process configuration and validation. Process defaults are stable for the lifetime of an entry;
   * no global properties or global SDK are modified. Returns null after close or when native
   * configuration is invalid.
   */
  public SdkLease acquire(final Map<String, String> overrides) {
    return acquire(overrides, null);
  }

  SdkLease acquire(final Map<String, String> overrides, final Definition definition) {
    // Do not invoke autoconfiguration for disabled runs: it can still resolve propagators.
    if (!"false"
        .equalsIgnoreCase(
            overrides.getOrDefault(
                "otel.sdk.disabled",
                System.getProperty("otel.sdk.disabled", System.getenv("OTEL_SDK_DISABLED"))))) {
      return null;
    }
    lifecycleLock.lock();
    try {
      if (closed) {
        return null;
      }
      final var resourceDefinition =
          definition == null
                  || definition.name() == null
                  || namedDefinitions.contains(definition)
                  || namedDefinitions.size() < MAX_NAMED_DEFINITIONS
              ? definition
              : new Definition(definition.kind(), null);
      final var key = new SettingsKey(overrides, resourceDefinition);
      var entry = entries.get(key);
      if (entry == null) {
        if (failedConfigurations.contains(key.settings())) {
          return null;
        }
        try {
          entry = createSdk(key);
        } catch (final ConfigurationException invalid) {
          if (failedConfigurations.size() == MAX_FAILED_CONFIGURATIONS) {
            failedConfigurations.removeFirst();
          }
          failedConfigurations.add(key.settings());
          // Native exception messages may contain raw endpoints, headers or configuration values.
          LOG.warning(
              "OpenTelemetry disabled for an invalid configuration. Check the OTEL environment,"
                  + " JVM properties and run overrides (including exporter protocol support).");
          return null;
        }
        entries.put(key, entry);
        if (resourceDefinition != null
            && resourceDefinition.name() != null
            && (entry.tracesEnabled || entry.metricsEnabled || entry.logsEnabled)) {
          namedDefinitions.add(resourceDefinition);
        }
      }
      entry.references++;
      return new SdkLease(entry);
    } finally {
      lifecycleLock.unlock();
    }
  }

  private SdkEntry createSdk(final SettingsKey key) {
    final var previous = Thread.currentThread().getContextClassLoader();
    try {
      // Hop plugins are child-first for OTel classes, but normal resource enumeration also sees
      // incompatible OTel providers in the host. Restrict service discovery to the plugin's URLs.
      final var pluginCl = serviceClassLoader;
      final var servicesOnly =
          new ClassLoader(pluginCl) {
            @Override
            public Enumeration<URL> getResources(final String name) throws IOException {
              if (name != null && name.startsWith("META-INF/services/")) {
                if (pluginCl instanceof URLClassLoader ucl) {
                  return ucl.findResources(name);
                }
                return pluginCl.getResources(name);
              }
              return super.getResources(name);
            }

            @Override
            public URL getResource(final String name) {
              if (name != null && name.startsWith("META-INF/services/")) {
                if (pluginCl instanceof URLClassLoader ucl) {
                  return ucl.findResource(name);
                }
                return pluginCl.getResource(name);
              }
              return super.getResource(name);
            }
          };
      Thread.currentThread().setContextClassLoader(servicesOnly);
      final var builder = AutoConfiguredOpenTelemetrySdk.builder();
      builder.disableShutdownHook().setServiceClassLoader(servicesOnly);
      // Only Hop's opt-in default belongs here. OTel itself owns signal defaults, environment/JVM
      // precedence, typed parsing, exporter selection and all exporter/processor configuration.
      builder.addPropertiesSupplier(() -> Map.of("otel.sdk.disabled", "true"));
      builder.addPropertiesCustomizer(ignored -> key.settings());
      builder.addResourceCustomizer(
          (resource, properties) -> {
            final var identity = resource.toBuilder().put("hop.telemetry.schema.version", 1L);
            final var definition = key.definition;
            if (definition != null) {
              identity.put("hop.definition.kind", definition.kind());
              if (definition.name() != null) {
                identity.put("hop." + definition.kind() + ".name", definition.name());
              }
            }
            if (hopVersion != null) {
              identity.put("hop.runtime.version", hopVersion);
            }
            final var pluginVersion = OtelSdkRegistry.class.getPackage().getImplementationVersion();
            if (pluginVersion != null) {
              identity.put("hop.plugin.version", pluginVersion.split(" ", 2)[0]);
            }
            return identity.build();
          });
      final var traces = new AtomicBoolean();
      final var metrics = new AtomicBoolean();
      final var logs = new AtomicBoolean();
      // Observe configured pipelines without replacing any processor, reader or exporter. In
      // particular, "none" and disabled SDKs never activate their Hop signal bridges.
      builder.addSpanProcessorCustomizer(
          (processor, properties) -> {
            traces.set(true);
            return processor;
          });
      builder.addMetricReaderCustomizer(
          (reader, properties) -> {
            metrics.set(true);
            return reader;
          });
      builder.addLogRecordProcessorCustomizer(
          (processor, properties) -> {
            logs.set(true);
            return processor;
          });
      final var sdk = builder.build().getOpenTelemetrySdk();
      sdkCount.incrementAndGet();
      return new SdkEntry(sdk, key, traces.get(), metrics.get(), logs.get());
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }

  /** Runs on a shutdown worker, never on a thread holding a lifecycle lock. */
  private void shutdownSdk(final OpenTelemetrySdk sdk) {
    final var previous = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(serviceClassLoader);
      sdk.shutdown().join(shutdownTimeoutMillis, TimeUnit.MILLISECONDS);
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }

  /** One acquisition of a shared SDK. Each handle releases its own reference at most once. */
  public final class SdkLease implements Closeable {
    private final SdkEntry entry;
    private final AtomicBoolean released = new AtomicBoolean();

    private SdkLease(final SdkEntry entry) {
      this.entry = entry;
    }

    public OpenTelemetry getOpenTelemetry() {
      return entry.sdk;
    }

    public boolean isTracesEnabled() {
      return entry.tracesEnabled;
    }

    public boolean isMetricsEnabled() {
      return entry.metricsEnabled;
    }

    public boolean isLogsEnabled() {
      return entry.logsEnabled;
    }

    @Override
    public void close() {
      if (!released.compareAndSet(false, true)) {
        return;
      }
      lifecycleLock.lock();
      try {
        if (!entry.shutdown && --entry.references == 0) {
          entries.remove(entry.key, entry);
          retire(entry);
        }
      } finally {
        lifecycleLock.unlock();
      }
    }
  }

  // Called under lifecycleLock so the submission cannot race with shutting down the executor.
  private void retire(final SdkEntry entry) {
    entry.shutdown = true;
    shutdowns.execute(() -> shutdownSdk(entry.sdk));
  }

  /** Shared ownership state, guarded by lifecycleLock, never exposed as a lease handle. */
  private static final class SdkEntry {
    private final OpenTelemetrySdk sdk;
    private final SettingsKey key;
    private final boolean tracesEnabled;
    private final boolean metricsEnabled;
    private final boolean logsEnabled;
    private int references;
    private boolean shutdown;

    private SdkEntry(
        final OpenTelemetrySdk sdk,
        final SettingsKey key,
        final boolean tracesEnabled,
        final boolean metricsEnabled,
        final boolean logsEnabled) {
      this.sdk = sdk;
      this.key = key;
      this.tracesEnabled = tracesEnabled;
      this.metricsEnabled = metricsEnabled;
      this.logsEnabled = logsEnabled;
    }
  }

  /** Immutable, normalized settings key (sorted) so equal configurations share one SDK. */
  private static final class SettingsKey {
    private final Map<String, String> settings;
    private final Definition definition;
    private final int hash;

    private SettingsKey(final Map<String, String> settings, final Definition definition) {
      this.settings = Collections.unmodifiableMap(new TreeMap<>(settings));
      this.definition = definition;
      this.hash = Objects.hash(this.settings, definition);
    }

    private Map<String, String> settings() {
      return settings;
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SettingsKey other)) {
        return false;
      }
      return settings.equals(other.settings) && Objects.equals(definition, other.definition);
    }

    @Override
    public int hashCode() {
      return hash;
    }
  }

  /**
   * Stops this owner, forcibly retiring all SDKs even if callers still hold leases, and waits a
   * bounded time for final export. Closing an outstanding lease afterwards is harmless.
   */
  @Override
  public void close() {
    beginClose();
    awaitShutdown();
  }

  /** Stops publication and schedules retirement without waiting for any exporters. */
  void beginClose() {
    lifecycleLock.lock();
    try {
      if (closed) {
        return;
      }
      closed = true;
      for (final var entry : entries.values()) {
        retire(entry);
      }
      entries.clear();
      namedDefinitions.clear();
      failedConfigurations.clear();
      shutdowns.shutdown();
    } finally {
      lifecycleLock.unlock();
    }
  }

  /** Waits for active and previously retired SDKs; callers must hold no lifecycle locks. */
  void awaitShutdown() {
    try {
      shutdowns.awaitTermination(shutdownTimeoutMillis, TimeUnit.MILLISECONDS);
    } catch (final InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** Number of SDK instances created (diagnostics). */
  public int sdkCount() {
    return sdkCount.get();
  }
}
