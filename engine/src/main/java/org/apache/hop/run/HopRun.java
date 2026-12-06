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

package org.apache.hop.run;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.Slf4jLoggingEventListener;
import org.apache.hop.core.plugins.JarCache;
import org.apache.hop.hop.Hop;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.HopMetadataUtil;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.ExecutionException;
import picocli.CommandLine.ParameterException;

@Getter
@Setter
@Command(versionProvider = HopVersionProvider.class)
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class HopRun extends HopRunBase implements Runnable, IHasHopMetadataProvider {

  public HopRun() {
    super();
  }

  public static void main(String[] args) {
    final int code;
    try (var owner = HopLifecycle.openOwner(HopLifecycle.OWNER_HOP_RUN)) {
      code = execute(args, owner);
    }
    System.exit(code);
  }

  private static int execute(final String[] args, final HopLifecycle.Owner owner) {
    HopEnvironment.startLoggingBackend(args);

    HopRun hopRun = new HopRun();

    try {
      // Create the command line options...
      //
      hopRun.cmd = new CommandLine(hopRun);

      if (args.length > 0) {
        hopRun.prepareInternalOptions(new CommandLine(hopRun), args);
      }

      // Apply the system properties to the JVM
      //
      hopRun.applySystemProperties();

      // Initialize the Hop environment: load plugins and more
      //
      try (var startup = Slf4jLoggingEventListener.bufferStandaloneStartup()) {
        HopEnvironment.init();
        ExtensionPointHandler.observe(
            LogChannel.GENERAL, null, HopExtensionPoint.HopRunProcessStarted, owner);
      }

      // Picks up the system settings in the variables
      //
      hopRun.buildVariableSpace();

      // Initialize the logging backend
      //
      HopLogStore.init();

      // Clear the jar file cache so that we don't waste memory...
      //
      JarCache.getInstance().clear();

      // Set up the metadata to use
      //
      hopRun.metadataProvider = HopMetadataUtil.getStandardHopMetadataProvider(hopRun.variables);
      HopMetadataInstance.setMetadataProvider(hopRun.metadataProvider);

      Hop.addMixinPlugins(hopRun.cmd, ConfigPlugin.CATEGORY_RUN);

      // This will calculate the option values and put them in HopRun or the plugin classes
      //
      CommandLine.ParseResult parseResult = hopRun.cmd.parseArgs(args);

      if (CommandLine.printHelpIfRequested(parseResult)) {
        return 1;
      } else {
        hopRun.run(owner);

        shutdownLineage();

        System.out.println("HopRun exit.");
        if (hopRun.isFinishedWithoutError()) {
          return 0;
        } else {
          return 1;
        }
      }
    } catch (ParameterException e) {
      System.err.println(e.getMessage());
      hopRun.cmd.usage(System.err);
      shutdownLineage();
      return 9;
    } catch (ExecutionException e) {
      System.err.println("Error found during execution!");
      System.err.println(Const.getStackTracker(e));

      shutdownLineage();
      return 1;
    } catch (Exception e) {
      System.err.println("General error found, something went horribly wrong!");
      System.err.println(Const.getStackTracker(e));

      shutdownLineage();
      return 2;
    }
  }

  /**
   * Deliver whatever lineage is still queued before the JVM goes away: the hub hands its queue to
   * the sinks and the sinks drain theirs (bounded by their drain timeout). Without it a short run
   * loses its terminal events, which the sinks send last, and a failed run loses the events emitted
   * before it failed. Call it before every System.exit() once a run may have started. Safe to call
   * when lineage is disabled, and a failure here never changes the exit code.
   */
  private static void shutdownLineage() {
    try {
      LineageHub.getInstance().shutdown();
    } catch (Exception e) {
      System.err.println("Error delivering the remaining lineage events: " + e.getMessage());
    }
  }

  public void applySystemProperties() {
    // Set some System properties if there were any
    //
    if (systemProperties != null) {
      for (String parameter : systemProperties) {
        String[] split = parameter.split("=", 2);
        String key = split.length > 0 ? split[0] : null;
        String value = split.length > 1 ? split[1] : null;
        if (StringUtils.isNotEmpty(key) && StringUtils.isNotEmpty(value)) {
          System.setProperty(key, value);
        }
      }
    }
  }

  private void prepareInternalOptions(CommandLine cmd, String[] args) {
    for (String arg : args) {
      if (arg.startsWith("-h") || arg.startsWith("--help")) {
        return;
      }
    }

    String[] helpArgs = new String[args.length + 1];
    System.arraycopy(args, 0, helpArgs, 0, args.length);
    helpArgs[args.length] = "-h";

    cmd.parseArgs(helpArgs);
  }
}
