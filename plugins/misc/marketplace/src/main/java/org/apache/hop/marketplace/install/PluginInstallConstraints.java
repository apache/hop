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

package org.apache.hop.marketplace.install;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.marketplace.catalog.OptionalPluginCatalog;
import org.apache.hop.marketplace.catalog.OptionalPluginInfo;

/**
 * Reusable install-time constraints for marketplace plugins.
 *
 * <p>The main constraint today is {@code exclusiveGroup}: a plugin may declare the group identity
 * of the variants it is mutually exclusive with (for example the OpenTelemetry light and full
 * variants both declare {@code org.apache.hop:opentelemetry}). Only one plugin of the same group
 * may be installed at a time; installing a second one is rejected before any download or staged
 * change happens.
 *
 * <p>The checks are deliberately provided as plain static helpers so the installer, the CLI
 * command, the environment applier, and the GUI selection all share the same policy without
 * depending on each other.
 */
public final class PluginInstallConstraints {

  /**
   * Evidence for installed or pending variants, shared by installer and whole-selection preflight.
   * Receipts remain authoritative even when files are missing (including pending activation and
   * uninstall). Catalog install paths also recognize unmanaged installs and staged trees without
   * inventing receipts. A queued copy or delete under such a path reserves the variant until the
   * pending change has been applied; queuing deletion is not proof that its jars are unloaded. Disk
   * recognition uses the catalog's existing conservative directory-presence convention.
   */
  public static List<InstalledVariant> readInstalledVariants(
      final Path hopHome, final String defaultGroupId, final ILogChannel log) throws HopException {
    final var installed = new ArrayList<InstalledVariant>();
    for (final var receipt : PluginInstaller.readAllReceipts(hopHome, log)) {
      final var groupId = StringUtils.defaultIfBlank(receipt.getGroupId(), defaultGroupId);
      installed.add(
          new InstalledVariant(
              OptionalPluginCatalog.lookup(groupId, receipt.getArtifactId()), receipt));
    }
    final var pending = new PendingChanges(hopHome).read();
    for (final var info : OptionalPluginCatalog.listOptional()) {
      if (StringUtils.isBlank(info.getExclusiveGroup())
          || StringUtils.isBlank(info.getInstallPath())) {
        continue;
      }
      final var stagedHome =
          hopHome.resolve(PluginInstaller.STAGING_DIR).resolve(info.getArtifactId());
      final var installPath = Path.of(info.getInstallPath()).normalize();
      if (OptionalPluginCatalog.isInstalledOnDisk(hopHome, info)
          || OptionalPluginCatalog.isInstalledOnDisk(stagedHome, info)
          || pending.stream()
              .anyMatch(change -> Path.of(change.target()).startsWith(installPath))) {
        installed.add(new InstalledVariant(info, null));
      }
    }
    return installed;
  }

  /** Punctuation used in GA identity: {@code groupId:artifactId}. */
  public static String groupArtifact(OptionalPluginInfo info) {
    if (info == null) {
      return null;
    }
    String groupId = info.getGroupId();
    String artifactId = info.getArtifactId();
    if (StringUtils.isBlank(groupId) || StringUtils.isBlank(artifactId)) {
      return null;
    }
    return groupId.trim() + ":" + artifactId.trim();
  }

  /**
   * Whether {@code candidate} conflicts with any of {@code installed} through their exclusive
   * groups: both have an exclusive group and the same GA identity (case-insensitive), and the
   * installed one is a different artifact. The receipts themselves never carry an exclusive group,
   * so callers enrich each receipt's artifactId against the optional-plugin catalog to obtain the
   * group.
   *
   * <p>Returns the description of the conflicting installed artifact, or {@code null} when there is
   * no conflict.
   */
  public static String exclusiveGroupConflict(
      OptionalPluginInfo candidate, List<InstalledVariant> installed) {
    if (candidate == null || StringUtils.isBlank(candidate.getExclusiveGroup())) {
      return null;
    }
    String candidateGa = candidate.getExclusiveGroup().trim();
    if (StringUtils.isBlank(candidateGa)) {
      return null;
    }
    if (installed == null) {
      return null;
    }
    for (InstalledVariant variant : installed) {
      if (variant == null || variant.info() == null) {
        continue;
      }
      final var artifactId =
          variant.receipt() == null
              ? variant.info().getArtifactId()
              : variant.receipt().getArtifactId();
      if (artifactId != null && artifactId.equals(candidate.getArtifactId())) {
        // Same artifact: an update of the same variant, not a cross-variant conflict.
        continue;
      }
      String otherGa = variant.info().getExclusiveGroup();
      if (StringUtils.isNotBlank(otherGa) && candidateGa.equalsIgnoreCase(otherGa.trim())) {
        return artifactId;
      }
    }
    return null;
  }

  /**
   * Collects the exclusive-group conflicts for a whole selection of candidates against {@code
   * installed}. Each candidate that conflicts with an installed artifact (different artifact, same
   * exclusive group) is reported under a value describing the installed artifact.
   */
  public static Map<OptionalPluginInfo, String> batchExclusiveGroupConflicts(
      List<OptionalPluginInfo> candidates, List<InstalledVariant> installed) {
    Map<OptionalPluginInfo, String> conflicts = new LinkedHashMap<>();
    if (candidates == null) {
      return conflicts;
    }
    for (OptionalPluginInfo candidate : candidates) {
      String conflict = exclusiveGroupConflict(candidate, installed);
      if (conflict != null) {
        conflicts.put(candidate, "installed plugin " + conflict);
      }
    }
    return conflicts;
  }

  /**
   * Collects every exclusive-group conflict of a selection: against already installed plugins and
   * between the selected plugins themselves. The value of each entry describes what the candidate
   * conflicts with, for example {@code installed plugin hop-tech-opentelemetry-light} or {@code
   * selected plugin hop-tech-opentelemetry-full}. Same-artifact pairs (an update of the same
   * variant) are never conflicts.
   */
  public static Map<OptionalPluginInfo, String> batchConflicts(
      List<OptionalPluginInfo> candidates, List<InstalledVariant> installed) {
    Map<OptionalPluginInfo, String> conflicts =
        new LinkedHashMap<>(batchExclusiveGroupConflicts(candidates, installed));
    if (candidates == null || candidates.size() < 2) {
      return conflicts;
    }
    for (int i = 0; i < candidates.size(); i++) {
      OptionalPluginInfo a = candidates.get(i);
      if (a == null || StringUtils.isBlank(a.getExclusiveGroup())) {
        continue;
      }
      String group = a.getExclusiveGroup().trim();
      for (int j = i + 1; j < candidates.size(); j++) {
        OptionalPluginInfo b = candidates.get(j);
        if (b == null
            || StringUtils.isBlank(b.getExclusiveGroup())
            || (a.getArtifactId() != null && a.getArtifactId().equals(b.getArtifactId()))) {
          continue;
        }
        if (group.equalsIgnoreCase(b.getExclusiveGroup().trim())) {
          conflicts.putIfAbsent(a, "selected plugin " + b.getArtifactId());
          conflicts.putIfAbsent(b, "selected plugin " + a.getArtifactId());
        }
      }
    }
    return conflicts;
  }

  /**
   * Builds a human-readable HopException from a batch conflict map, or {@code null} when there is
   * no conflict.
   */
  public static HopException batchConflictError(
      Map<OptionalPluginInfo, String> conflicts, String action) {
    if (conflicts == null || conflicts.isEmpty()) {
      return null;
    }
    List<String> lines = new ArrayList<>();
    for (Map.Entry<OptionalPluginInfo, String> e : conflicts.entrySet()) {
      OptionalPluginInfo info = e.getKey();
      lines.add(
          "  - "
              + (info == null || StringUtils.isBlank(info.getArtifactId())
                  ? "(unknown plugin)"
                  : info.getArtifactId())
              + " is mutually exclusive with "
              + e.getValue()
              + " (exclusive group "
              + (info == null ? "" : info.getExclusiveGroup())
              + "). Uninstall or remove the other variant first; if changes are pending, restart Hop first.");
    }
    return new HopException(
        "Cannot "
            + action
            + ": "
            + lines.size()
            + " exclusive-group conflict(s):\n"
            + String.join("\n", lines));
  }

  /**
   * Installed variant view used by the constraint checks: catalog identity and exclusive group,
   * with an optional receipt. A null receipt denotes filesystem or pending-change evidence only.
   */
  public record InstalledVariant(OptionalPluginInfo info, InstallReceipt receipt) {}
}
