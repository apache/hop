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

package org.apache.hop.marketplace.xp;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.AvailablePlugin;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.marketplace.catalog.OptionalPluginCatalog;
import org.apache.hop.marketplace.catalog.OptionalPluginInfo;
import org.apache.hop.marketplace.catalog.PluginDiscovery;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.apache.hop.marketplace.env.EnvironmentApplier;
import org.apache.hop.marketplace.env.EnvironmentDrift;
import org.apache.hop.marketplace.install.HopHome;
import org.apache.hop.marketplace.install.PluginInstaller;

/**
 * Lets plugins that do not depend on the marketplace, such as templates, check and install the
 * plugins an install spec lists. Uses the same code as {@code hop marketplace validate} and {@code
 * hop marketplace apply}, without {@code --prune}.
 */
@ExtensionPoint(
    id = "PluginInstallServiceExtensionPoint",
    description = "Provides plugin checks and installs to other plugins",
    extensionPointId = "HopPluginInstallService")
public class PluginInstallServiceExtensionPoint
    implements IExtensionPoint<PluginInstallServiceLocator.Request> {

  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, PluginInstallServiceLocator.Request request) {
    request.setService(new MarketplaceInstallService());
  }

  static class MarketplaceInstallService implements IPluginInstallService {
    private final ILogChannel log = new LogChannel("Marketplace");

    @Override
    public List<String> findMissing(HopInstallSpec spec) throws HopException {
      EnvironmentDrift drift = applier().validate(spec);
      List<String> missing = new ArrayList<>(drift.getMissingPlugins());
      missing.addAll(drift.getVersionMismatches());
      missing.addAll(drift.getMissingDependencies());
      return missing;
    }

    @Override
    public void install(HopInstallSpec spec) throws HopException {
      applier().apply(spec, false);
    }

    @Override
    public List<AvailablePlugin> findAvailable(String filter) throws HopException {
      Path hopHome = HopHome.resolve();
      MarketplaceConfig config = MarketplaceConfig.load();
      if (!config.isEnabled()) {
        throw new HopException("Marketplace is disabled in hop-config.json");
      }
      List<AvailablePlugin> available = new ArrayList<>();
      for (OptionalPluginInfo info : PluginDiscovery.query(filter, null, config, log)) {
        available.add(
            new AvailablePlugin(
                StringUtils.defaultIfBlank(info.getGroupId(), config.getGroupId()),
                info.getArtifactId(),
                StringUtils.defaultString(info.getVersion()),
                StringUtils.defaultString(info.getName()),
                StringUtils.defaultString(info.getCategory()),
                StringUtils.defaultString(info.getDescription()),
                StringUtils.defaultIfBlank(info.getSource(), "apache"),
                OptionalPluginCatalog.isInstalledOnDisk(hopHome, info)
                    || PluginInstaller.readReceipt(hopHome, info.getArtifactId()) != null));
      }
      return available;
    }

    private EnvironmentApplier applier() throws HopException {
      return new EnvironmentApplier(log, HopHome.resolve(), MarketplaceConfig.load());
    }
  }
}
