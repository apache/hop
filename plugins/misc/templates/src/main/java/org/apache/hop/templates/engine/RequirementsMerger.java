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

package org.apache.hop.templates.engine;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;

/**
 * Merges a template's requirements into a project's hop-env.yaml. Nothing is removed and nothing is
 * downgraded: a plugin or jar that is listed already keeps its version unless the template asks for
 * a newer one.
 */
public final class RequirementsMerger {

  private RequirementsMerger() {}

  /**
   * Merge {@code required} into {@code existing}, which is changed.
   *
   * @return what was added or raised, empty when nothing changed
   */
  public static List<String> merge(HopInstallSpec existing, HopInstallSpec required) {
    List<String> changes = new ArrayList<>();
    for (HopInstallSpec.PluginRef plugin : nullSafe(required.getPlugins())) {
      if (StringUtils.isBlank(plugin.getArtifactId())) {
        continue;
      }
      HopInstallSpec.PluginRef current = findPlugin(existing, plugin.getArtifactId());
      if (current == null) {
        HopInstallSpec.PluginRef copy = new HopInstallSpec.PluginRef();
        copy.setGroupId(plugin.getGroupId());
        copy.setArtifactId(plugin.getArtifactId());
        copy.setVersion(plugin.getVersion());
        existing.getPlugins().add(copy);
        changes.add("plugin " + describe(plugin.getArtifactId(), plugin.getVersion()) + " added");
      } else if (isNewer(plugin.getVersion(), current.getVersion())) {
        changes.add(
            "plugin "
                + plugin.getArtifactId()
                + " raised from "
                + current.getVersion()
                + " to "
                + plugin.getVersion());
        current.setVersion(plugin.getVersion());
      }
    }
    for (HopInstallSpec.DependencyRef dependency : nullSafe(required.getDependencies())) {
      if (StringUtils.isAnyBlank(dependency.getGroupId(), dependency.getArtifactId())) {
        continue;
      }
      HopInstallSpec.DependencyRef current = findDependency(existing, dependency);
      if (current == null) {
        HopInstallSpec.DependencyRef copy = new HopInstallSpec.DependencyRef();
        copy.setGroupId(dependency.getGroupId());
        copy.setArtifactId(dependency.getArtifactId());
        copy.setVersion(dependency.getVersion());
        copy.setTarget(dependency.getTarget());
        existing.getDependencies().add(copy);
        changes.add(
            "jar "
                + describe(
                    dependency.getGroupId() + ":" + dependency.getArtifactId(),
                    dependency.getVersion())
                + " added");
      } else if (isNewer(dependency.getVersion(), current.getVersion())) {
        changes.add(
            "jar "
                + dependency.getArtifactId()
                + " raised from "
                + current.getVersion()
                + " to "
                + dependency.getVersion());
        current.setVersion(dependency.getVersion());
      }
    }
    return changes;
  }

  /**
   * A version raises an existing one only when both are exact and it is newer. A blank version
   * means "the same as Hop", which is never replaced by an exact one or the other way around.
   */
  private static boolean isNewer(String wanted, String current) {
    if (StringUtils.isAnyBlank(wanted, current)) {
      return false;
    }
    return HopVersions.compare(wanted, current) > 0;
  }

  private static HopInstallSpec.PluginRef findPlugin(HopInstallSpec spec, String artifactId) {
    for (HopInstallSpec.PluginRef plugin : nullSafe(spec.getPlugins())) {
      if (artifactId.equals(plugin.getArtifactId())) {
        return plugin;
      }
    }
    return null;
  }

  private static HopInstallSpec.DependencyRef findDependency(
      HopInstallSpec spec, HopInstallSpec.DependencyRef wanted) {
    for (HopInstallSpec.DependencyRef dependency : nullSafe(spec.getDependencies())) {
      if (wanted.getGroupId().equals(dependency.getGroupId())
          && wanted.getArtifactId().equals(dependency.getArtifactId())) {
        return dependency;
      }
    }
    return null;
  }

  private static String describe(String name, String version) {
    return StringUtils.isBlank(version) ? name : name + ":" + version;
  }

  private static <T> List<T> nullSafe(List<T> list) {
    return list == null ? List.of() : list;
  }
}
