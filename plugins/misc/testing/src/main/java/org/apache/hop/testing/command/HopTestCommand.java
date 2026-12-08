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

package org.apache.hop.testing.command;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.testing.PipelineUnitTest;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * {@code hop test} - run the pipeline unit tests of a project, a folder or a pipeline.
 *
 * <p>Exits 0 when every test passed, 1 when a test failed or could not run or a result file could
 * not be written, and 2 when no test could be run at all: no tests found, an unknown test name, or
 * a target that doesn't exist. Relative paths are relative to the folder the command is run from.
 */
@Getter
@Setter
@Command(
    name = "test",
    mixinStandardHelpOptions = true,
    versionProvider = HopVersionProvider.class,
    description =
        "Run the pipeline unit tests of a project, of the pipelines in a folder, or of one"
            + " pipeline. Exits 0 when all tests pass, 1 when a test fails or can't run, 2 when"
            + " no test could be run.")
@HopCommand(id = "test", description = "Run pipeline unit tests")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class HopTestCommand implements Callable<Integer>, IHopCommand, IHasHopMetadataProvider {

  /** Every test passed. */
  public static final int EXIT_PASSED = 0;

  /** A test failed or could not run. */
  public static final int EXIT_FAILED = 1;

  /** No test could be run. */
  public static final int EXIT_NOTHING_RUN = 2;

  @Parameters(
      index = "0",
      arity = "0..1",
      paramLabel = "<file|folder>",
      description =
          "Run only the tests of this pipeline, or of the pipelines in this folder and its"
              + " subfolders. Default: all tests of the project.")
  private String target;

  @Option(
      names = {"-t", "--test"},
      paramLabel = "<name>",
      description = "Run this unit test; repeat to run several")
  private List<String> testNames = new ArrayList<>();

  @Option(
      names = "--json",
      paramLabel = "<file>",
      description = "Write the results to this JSON file")
  private String jsonFile;

  @Option(
      names = "--junit",
      paramLabel = "<file>",
      description = "Write the results to this JUnit XML file, for a CI server")
  private String junitFile;

  @Option(
      names = {"-l", "--level"},
      paramLabel = "<level>",
      description =
          "The log level of the pipelines: Nothing, Error, Minimal, Basic, Detailed,"
              + " Debug or Rowlevel. Default: ${DEFAULT-VALUE}.")
  private String level = "Basic";

  private CommandLine cmd;
  private IVariables variables;
  private MultiMetadataProvider metadataProvider;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    // -j and -e, from the projects plugin, as hop run has them
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_TEST);
  }

  /**
   * A path as the user meant it: relative to the folder the command was typed in. The launcher
   * starts Java in the Hop installation, so without this a relative path pointed inside it.
   */
  String fromOrigin(String path) {
    if (StringUtils.isEmpty(path)) {
      return path;
    }
    String resolved = variables.resolve(path);
    if (resolved.contains("://") || Paths.get(resolved).isAbsolute()) {
      return resolved;
    }
    String origin = System.getProperty("hop.origin.dir");
    if (StringUtils.isEmpty(origin)) {
      origin = System.getProperty("user.dir");
    }
    return Paths.get(origin).resolve(resolved).normalize().toString();
  }

  @Override
  public Integer call() {
    ILogChannel log = new LogChannel("hop test");
    try {
      if (cmd != null) {
        for (Object mixin : cmd.getMixins().values()) {
          if (mixin instanceof IConfigOptions options) {
            options.handleOption(log, this, variables);
          }
        }
      }
      UnitTestRunner runner =
          new UnitTestRunner(
              metadataProvider,
              variables,
              new SimpleLoggingObject("hop test", LoggingObjectType.GENERAL, null),
              LogLevel.lookupCode(level));
      List<PipelineUnitTest> tests = runner.select(testNames, fromOrigin(target));
      if (tests.isEmpty()) {
        System.err.println(
            StringUtils.isEmpty(target)
                ? "No unit tests found"
                : "No unit tests found for '" + target + "'");
        return EXIT_NOTHING_RUN;
      }
      List<UnitTestRunner.Outcome> outcomes = new ArrayList<>();
      for (PipelineUnitTest test : tests) {
        outcomes.add(runner.run(test));
      }
      UnitTestReport report = new UnitTestReport(outcomes);
      System.out.println(report.toText());
      boolean written = true;
      try {
        if (StringUtils.isNotEmpty(jsonFile)) {
          UnitTestReport.write(fromOrigin(jsonFile), report.toJson());
        }
        if (StringUtils.isNotEmpty(junitFile)) {
          UnitTestReport.write(fromOrigin(junitFile), report.toJUnitXml());
        }
      } catch (Exception e) {
        // The tests ran: a result file that can't be written fails the run, it isn't "nothing ran"
        System.err.println("Error: " + e.getMessage());
        written = false;
      }
      return report.isSuccess() && written ? EXIT_PASSED : EXIT_FAILED;
    } catch (Exception e) {
      System.err.println("Error: " + e.getMessage());
      return EXIT_NOTHING_RUN;
    }
  }
}
