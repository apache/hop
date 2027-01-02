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

package org.apache.hop.core.plugins.installspec;

import java.util.List;
import org.apache.hop.core.exception.HopException;

/**
 * Checks and installs the plugins and jars of an install spec, for plugins that do not depend on
 * the marketplace. The marketplace provides the implementation; obtain it with {@link
 * PluginInstallServiceLocator#find}.
 */
public interface IPluginInstallService {

  /**
   * @return the plugins and jars of {@code spec} that are not installed, or are installed in
   *     another version, as {@code groupId:artifactId:version} or a short explanation
   */
  List<String> findMissing(HopInstallSpec spec) throws HopException;

  /**
   * Install what {@code spec} lists and is missing. Nothing is removed. The changes take effect
   * when Hop starts again.
   */
  void install(HopInstallSpec spec) throws HopException;

  /**
   * The plugins to choose from: the optional plugins of Hop, and those of the repositories that are
   * set up to be browsed.
   *
   * @param filter a text to find in their id, name, category or description, or blank for all
   */
  default List<AvailablePlugin> findAvailable(String filter) throws HopException {
    return List.of();
  }
}
