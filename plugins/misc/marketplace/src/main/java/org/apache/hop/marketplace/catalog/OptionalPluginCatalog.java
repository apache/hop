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

package org.apache.hop.marketplace.catalog;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.yaml.snakeyaml.Yaml;

/**
 * Catalog of marketplace-optional plugins loaded from {@code optional-plugins.yaml} on the
 * classpath (source of truth for Wave 1+ optional plugins and full-client-env generation).
 */
public final class OptionalPluginCatalog {
  private static final String CONST_TRANSFORMS = "Transforms";
  private static final String CONST_TECHNOLOGY = "Technology";

  public static final String REGISTRY_RESOURCE =
      "/org/apache/hop/marketplace/optional-plugins.yaml";

  private static final List<OptionalPluginInfo> PLUGINS = loadRegistry();

  private OptionalPluginCatalog() {}

  public static List<OptionalPluginInfo> listWave1() {
    return listOptional();
  }

  /** All marketplace-optional plugins from the registry. */
  public static List<OptionalPluginInfo> listOptional() {
    return PLUGINS;
  }

  /**
   * Case-insensitive substring filter over artifactId, name, category, description, and
   * installPath. Blank filter returns all optional plugins.
   */
  public static List<OptionalPluginInfo> query(String filter) {
    if (StringUtils.isBlank(filter)) {
      return listOptional();
    }
    String needle = filter.trim().toLowerCase();
    List<OptionalPluginInfo> matches = new ArrayList<>();
    for (OptionalPluginInfo info : PLUGINS) {
      if (matchesFilter(info, needle)) {
        matches.add(info);
      }
    }
    return Collections.unmodifiableList(matches);
  }

  private static boolean matchesFilter(OptionalPluginInfo info, String needleLower) {
    return containsIgnoreCase(info.getArtifactId(), needleLower)
        || containsIgnoreCase(info.getName(), needleLower)
        || containsIgnoreCase(info.getCategory(), needleLower)
        || containsIgnoreCase(info.getDescription(), needleLower)
        || containsIgnoreCase(info.getInstallPath(), needleLower);
  }

  private static boolean containsIgnoreCase(String value, String needleLower) {
    return value != null && value.toLowerCase().contains(needleLower);
  }

  public static boolean isInstalledOnDisk(Path hopHome, OptionalPluginInfo info) {
    if (StringUtils.isNotBlank(info.getInstallMarker())) {
      return Files.exists(hopHome.resolve(info.getInstallMarker()));
    }
    if (info.getInstallPath() == null) {
      return false;
    }
    Path path = hopHome.resolve(info.getInstallPath());
    return Files.isDirectory(path);
  }

  /**
   * Returns the first registry entry matching the given group and artifact, or {@code null} when
   * the registry does not know this plugin.
   */
  public static OptionalPluginInfo lookup(String groupId, String artifactId) {
    if (StringUtils.isBlank(artifactId)) {
      return null;
    }
    for (OptionalPluginInfo info : PLUGINS) {
      if (artifactId.equals(info.getArtifactId())
          && (StringUtils.isBlank(groupId)
              || StringUtils.isBlank(info.getGroupId())
              || groupId.equals(info.getGroupId()))) {
        return info;
      }
    }
    return null;
  }

  private static List<OptionalPluginInfo> loadRegistry() {
    try (InputStream in = OptionalPluginCatalog.class.getResourceAsStream(REGISTRY_RESOURCE)) {
      if (in == null) {
        return Collections.unmodifiableList(fallbackCatalog());
      }
      Yaml yaml = new Yaml();
      Object loaded = yaml.load(in);
      if (!(loaded instanceof Map)) {
        return Collections.unmodifiableList(fallbackCatalog());
      }
      Map<String, Object> root = (Map<String, Object>) loaded;
      Object pluginsObj = root.get("plugins");
      if (!(pluginsObj instanceof List)) {
        return Collections.unmodifiableList(fallbackCatalog());
      }
      List<OptionalPluginInfo> result = new ArrayList<>();
      for (Object entry : (List<?>) pluginsObj) {
        if (!(entry instanceof Map)) {
          continue;
        }
        Map<String, Object> m = (Map<String, Object>) entry;
        String artifactId = stringVal(m.get("artifactId"));
        if (StringUtils.isBlank(artifactId)) {
          continue;
        }
        OptionalPluginInfo info =
            new OptionalPluginInfo(
                artifactId,
                stringVal(m.get("name")),
                stringVal(m.get("category")),
                stringVal(m.get("description")),
                stringVal(m.get("installPath")));
        info.setGroupId(stringVal(m.get("groupId")));
        info.setVersion(stringVal(m.get("version")));
        info.setSource(stringVal(m.get("source")));
        info.setExclusiveGroup(stringVal(m.get("exclusiveGroup")));
        info.setInstallMarker(stringVal(m.get("installMarker")));
        Object fullClient = m.get("fullClient");
        info.setFullClient(fullClient == null ? null : Boolean.valueOf(String.valueOf(fullClient)));
        result.add(info);
      }
      if (result.isEmpty()) {
        return Collections.unmodifiableList(fallbackCatalog());
      }
      return Collections.unmodifiableList(result);
    } catch (Exception e) {
      return Collections.unmodifiableList(fallbackCatalog());
    }
  }

  private static String stringVal(Object o) {
    return o == null ? null : String.valueOf(o);
  }

  /** Hard-coded fallback if the registry resource is missing (tests / broken packaging). */
  private static List<OptionalPluginInfo> fallbackCatalog() {
    List<OptionalPluginInfo> wave1 = new ArrayList<>();
    wave1.add(
        new OptionalPluginInfo(
            "hop-engines-spark",
            "Native Spark engine",
            "Engines",
            "Run pipelines on Apache Spark (local or cluster).",
            "plugins/engines/spark"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-engines-beam",
            "Apache Beam engine",
            "Engines",
            "Beam pipeline engine and transforms (includes the Beam SDKs).",
            "plugins/engines/beam"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-transform-script",
            "Script transform",
            CONST_TRANSFORMS,
            "Scripting transform with embedded language runtimes.",
            "plugins/transforms/script"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-tech-cassandra",
            "Cassandra",
            CONST_TECHNOLOGY,
            "Apache Cassandra input/output and related tech.",
            "plugins/tech/cassandra"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-transform-tika",
            "Apache Tika",
            CONST_TRANSFORMS,
            "Extract text and metadata from documents via Apache Tika.",
            "plugins/transforms/tika"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-transform-drools",
            "Drools",
            CONST_TRANSFORMS,
            "Business rules with Drools.",
            "plugins/transforms/drools"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-tech-parquet",
            "Parquet",
            CONST_TECHNOLOGY,
            "Parquet file format support.",
            "plugins/tech/parquet"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-transform-stanfordnlp",
            "Stanford NLP",
            CONST_TRANSFORMS,
            "Natural language processing with Stanford NLP.",
            "plugins/transforms/stanfordnlp"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-tech-arrow",
            "Apache Arrow",
            CONST_TECHNOLOGY,
            "Apache Arrow integration.",
            "plugins/tech/arrow"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-tech-dropbox",
            "Dropbox",
            CONST_TECHNOLOGY,
            "Dropbox VFS and related support.",
            "plugins/tech/dropbox"));
    wave1.add(
        new OptionalPluginInfo(
            "hop-transform-edi2xml",
            "EDI to XML",
            CONST_TRANSFORMS,
            "Convert EDI messages to XML.",
            "plugins/transforms/edi2xml"));
    return wave1;
  }

  /** Artifact ids only (for tests / tooling). */
  public static List<String> artifactIds() {
    List<String> ids = new ArrayList<>();
    for (OptionalPluginInfo info : PLUGINS) {
      ids.add(info.getArtifactId());
    }
    return ids;
  }

  /** Expose registry as simple maps for tests. */
  public static Map<String, String> installPathsByArtifactId() {
    Map<String, String> map = new LinkedHashMap<>();
    for (OptionalPluginInfo info : PLUGINS) {
      map.put(info.getArtifactId(), info.getInstallPath());
    }
    return map;
  }
}
