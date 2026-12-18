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

package org.apache.hop.templates.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;

/**
 * The plugins and jars a template needs, with the same fields and meaning as in hop-env.yaml: a
 * version is exact, and a blank version means the version of Hop itself. They are merged into the
 * project's hop-env.yaml when the template is added.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateRequirements {
  private List<HopInstallSpec.PluginRef> plugins = new ArrayList<>();
  private List<HopInstallSpec.DependencyRef> dependencies = new ArrayList<>();

  public boolean isEmpty() {
    return (plugins == null || plugins.isEmpty())
        && (dependencies == null || dependencies.isEmpty());
  }

  /** These requirements as an install spec, for a merge or a check. */
  public HopInstallSpec toInstallSpec() {
    HopInstallSpec spec = new HopInstallSpec();
    if (plugins != null) {
      spec.getPlugins().addAll(plugins);
    }
    if (dependencies != null) {
      spec.getDependencies().addAll(dependencies);
    }
    return spec;
  }
}
