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

package org.apache.hop.schema;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class HopSchemaCommandTest {

  @TempDir Path folder;

  /** Run hop schema with these arguments: the exit code, and what it printed. */
  private static Object[] run(String... args) throws Exception {
    HopSchemaCommand command = new HopSchemaCommand();
    CommandLine commandLine = new CommandLine(command);
    command.initialize(commandLine, new Variables(), null);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    command.setOut(new PrintStream(out, true, UTF_8));
    command.setErr(new PrintStream(err, true, UTF_8));
    commandLine.parseArgs(args);
    int exitCode = command.call();
    return new Object[] {exitCode, out.toString(UTF_8), err.toString(UTF_8)};
  }

  /** A pipeline with one Dummy whose distribute setting is given twice. */
  private Path pipelineWithASettingTwice() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("twice");
    pipelineMeta.addTransform(new TransformMeta("Dummy", "read", new DummyMeta()));
    String xml =
        (XmlHandler.getXmlHeader() + pipelineMeta.getXml(new Variables()))
            .replaceFirst(
                "<distribute>(\\w)</distribute>",
                "<distribute>$1</distribute>\n<distribute>N</distribute>");
    Path file = folder.resolve("twice.hpl");
    Files.writeString(file, xml, UTF_8);
    return file;
  }

  @Test
  void validateReportsWhatHopLeavesOut() throws Exception {
    Path file = pipelineWithASettingTwice();

    Object[] result = run("--validate", file.toString());

    assertEquals(1, result[0], result[2].toString());
    String text = result[1].toString();
    assertTrue(text.contains(file + ": error at line "), text);
    assertTrue(
        text.contains("in transform 'read' (Dummy): <distribute> is given more than once"), text);
    assertTrue(text.contains("1 file validated: 1 error, 0 warnings"), text);
  }

  @Test
  void validateWritesTheFindingsAsJson() throws Exception {
    Path file = pipelineWithASettingTwice();

    Object[] result = run("--validate", file.toString(), "--json");

    assertEquals(1, result[0], result[2].toString());
    JsonNode document = new ObjectMapper().readTree(result[1].toString());
    assertEquals(1, document.get("errors").asInt());
    assertEquals(0, document.get("warnings").asInt());
    JsonNode fileNode = document.get("files").get(0);
    assertEquals(file.toString(), fileNode.get("file").asText());
    JsonNode finding = fileNode.get("findings").get(0);
    assertEquals("ERROR", finding.get("severity").asText());
    assertEquals("ROUND_TRIP", finding.get("check").asText());
    assertEquals("transform 'read' (Dummy)", finding.get("part").asText());
    int line =
        (int)
                Files.readString(file)
                    .substring(0, Files.readString(file).lastIndexOf("<distribute>"))
                    .chars()
                    .filter(c -> c == '\n')
                    .count()
            + 1;
    assertEquals(line, finding.get("line").asInt());
    assertTrue(finding.get("message").asText().contains("more than once"));
  }

  @Test
  void aRelativePathIsRelativeToWhereHopWasRun() {
    String before = System.getProperty("hop.origin.dir");
    try {
      Path origin = folder.toAbsolutePath();
      System.setProperty("hop.origin.dir", origin.toString());
      assertEquals(
          origin.resolve("pipelines").resolve("load.hpl").toString(),
          HopSchemaCommand.fromOrigin(Path.of("pipelines", "load.hpl").toString()));
      String absolute = origin.resolve("load.hpl").toString();
      assertEquals(absolute, HopSchemaCommand.fromOrigin(absolute));
      assertEquals("s3://bucket/load.hpl", HopSchemaCommand.fromOrigin("s3://bucket/load.hpl"));
      System.clearProperty("hop.origin.dir");
      assertEquals("load.hpl", HopSchemaCommand.fromOrigin("load.hpl"));
    } finally {
      if (before == null) {
        System.clearProperty("hop.origin.dir");
      } else {
        System.setProperty("hop.origin.dir", before);
      }
    }
  }

  @Test
  void jsonOnlyGoesWithValidate() throws Exception {
    Object[] result = run("--list-xsd", "--json");

    assertEquals(1, result[0]);
    assertTrue(
        result[2].toString().contains("--json only goes with --validate"), result[2].toString());
  }

  @Test
  void theStandardHelpAndVersionOptionsStillWork() {
    CommandLine commandLine = new CommandLine(new HopSchemaCommand());

    assertTrue(commandLine.parseArgs("--help").isUsageHelpRequested());
    assertTrue(commandLine.parseArgs("-h").isUsageHelpRequested());
    assertTrue(commandLine.parseArgs("--version").isVersionHelpRequested());
    assertTrue(commandLine.parseArgs("-V").isVersionHelpRequested());
  }

  @Test
  void validateTakesOneOrMoreFiles() {
    HopSchemaCommand command = new HopSchemaCommand();

    new CommandLine(command).parseArgs("--validate", "load.hpl", "main.hwf");

    assertEquals(List.of("load.hpl", "main.hwf"), command.getValidate());
  }

  /** Stands in for the -j option the projects plugin adds after the command. */
  public static final class ProjectOption implements IConfigOptions {
    @CommandLine.Option(names = "-j")
    private String project;

    private IHasHopMetadataProvider handledFor;

    @Override
    public boolean handleOption(
        ILogChannel log, IHasHopMetadataProvider hasHopMetadataProvider, IVariables variables) {
      handledFor = hasHopMetadataProvider;
      variables.setVariable("ENABLED_PROJECT", project);
      return project != null;
    }
  }

  /** Stands in for a -j naming a project that isn't there. */
  public static final class MissingProjectOption implements IConfigOptions {
    @CommandLine.Option(names = "-j")
    private String project;

    @Override
    public boolean handleOption(
        ILogChannel log, IHasHopMetadataProvider hasHopMetadataProvider, IVariables variables)
        throws HopException {
      throw new HopException("Project 'nope' couldn't be found");
    }
  }

  @Test
  void projectOptionsAfterTheCommandAreHandledBeforeItRuns() throws Exception {
    HopSchemaCommand command = new HopSchemaCommand();
    CommandLine commandLine = new CommandLine(command);
    ProjectOption option = new ProjectOption();
    commandLine.addMixin("projects", option);
    Variables variables = new Variables();
    command.initialize(commandLine, variables, null);
    command.setOut(new PrintStream(new ByteArrayOutputStream(), true, UTF_8));

    commandLine.parseArgs("-j", "my-project", "--list-xsd");
    assertEquals(0, command.call());

    assertSame(command, option.handledFor, "the command gets the project's metadata");
    assertEquals("my-project", variables.getVariable("ENABLED_PROJECT"));
  }

  @Test
  void aProjectThatCantBeEnabledEndsTheCommand() throws Exception {
    HopSchemaCommand command = new HopSchemaCommand();
    CommandLine commandLine = new CommandLine(command);
    commandLine.addMixin("projects", new MissingProjectOption());
    command.initialize(commandLine, new Variables(), null);
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    command.setOut(new PrintStream(new ByteArrayOutputStream(), true, UTF_8));
    command.setErr(new PrintStream(err, true, UTF_8));

    commandLine.parseArgs("--list-xsd");
    assertEquals(1, command.call());
    assertTrue(
        err.toString(UTF_8).contains("Project 'nope' couldn't be found"), err.toString(UTF_8));
  }
}
