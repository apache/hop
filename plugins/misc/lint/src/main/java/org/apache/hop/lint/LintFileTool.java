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

package org.apache.hop.lint;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.lint.registry.LintConfigurationException;

/**
 * {@code lint_file}: what {@code hop lint} finds in a file of the project, or in the file as one of
 * the caller's proposals would leave it, before it is applied. Served by {@code hop mcp serve} when
 * the Lint plugin is installed.
 *
 * <p>Of Hop's own checks it runs only the static ones, not the {@code check()} of each transform
 * and action that {@code hop lint} runs too: those can run what the file holds.
 */
@AgentTool(
    id = LintFileTool.ID,
    name = "Lint file",
    description = "What hop lint finds in a file of the project, or in a proposal")
public class LintFileTool implements IAgentTool {

  public static final String ID = "lint_file";

  static final String PATH = "path";
  static final String PROPOSAL = "proposal";
  static final String EXCLUDED = "excluded";

  static final String DESCRIPTION =
      "Lints a pipeline (.hpl), workflow (.hwf) or metadata file of the project with the project's"
          + " lint rules, its hop-lint.yml. Give either path, the file relative"
          + " to the project home, or proposal, the id of one of your proposals, to lint the file"
          + " as the proposal would leave it before you apply it. Returns the path, a summary with"
          + " the number of findings by severity, and the findings as hop lint -f json reports"
          + " them: ruleId, ruleName, severity, message, file, origin, source (the transform,"
          + " action or metadata object) and tags. Of Hop's own checks it runs only the static"
          + " ones: it runs nothing and connects to nothing, so hop lint can find more. With"
          + " excluded: true the hop-lint.yml excludes the file, and nothing was checked.";

  static final String INPUT_SCHEMA =
      """
      {"type": "object",
       "properties": {
         "path": {"type": "string",
           "description": "The file, relative to the project home, such as pipelines/load.hpl"},
         "proposal": {"type": "string",
           "description": "The id of one of your proposals, to lint the file as it would leave it"}}}
      """;

  @Override
  public String getDescription() {
    return DESCRIPTION;
  }

  @Override
  public String getInputSchema() {
    return INPUT_SCHEMA;
  }

  /**
   * The propose scope, though it changes nothing: a finding can quote a setting, such as the SQL of
   * a transform, and the read scope gives no settings. It is also the scope of the proposals it
   * lints.
   */
  @Override
  public AgentToolScope getScope() {
    return AgentToolScope.PROPOSE;
  }

  @Override
  public Object call(Map<String, Object> arguments, IAgentToolContext context) throws HopException {
    String path = text(arguments, PATH);
    String proposalId = text(arguments, PROPOSAL);
    if ((path == null) == (proposalId == null)) {
      throw new IllegalArgumentException("Give either path or proposal");
    }

    AgentToolChange change = null;
    if (proposalId != null) {
      AgentToolProposal proposal = context.getProposal(proposalId);
      if (proposal == null) {
        throw new IllegalArgumentException("You have no proposal " + proposalId);
      }
      change = proposal.change();
      if (change == null || change.content() == null) {
        throw new IllegalArgumentException("Proposal " + proposalId + " holds no file to lint");
      }
      path = change.path();
    }
    if (!isLintable(path)) {
      throw new IllegalArgumentException(
          "hop lint lints a pipeline (.hpl), a workflow (.hwf) or a metadata file"
              + " (metadata/<type>/<name>.json), not "
              + path);
    }

    File target = localFile(context.getProjectFile(path), path);
    if (change == null && !target.isFile()) {
      throw new IllegalArgumentException("The project has no file " + path);
    }

    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PATH, path);
    if (proposalId != null) {
      result.put(PROPOSAL, proposalId);
    }
    result.putAll(lint(target, change, context));
    return result;
  }

  /** The report of hop lint -f json on the target, or on the target as the change leaves it. */
  private static Map<String, Object> lint(
      File target, AgentToolChange change, IAgentToolContext context) throws HopException {
    // hop lint reads local files: the change goes to a file of its own, outside the project,
    // and is linted as the target.
    Path content = null;
    try {
      LintRun run = new LintRun();
      run.setTarget(target);
      // The agent can lint what it wrote itself, before anyone has looked at it.
      run.setStaticChecksOnly(true);
      if (change != null) {
        content = Files.createTempFile("hop-lint-file-", "-" + target.getName());
        Files.writeString(content, change.content(), StandardCharsets.UTF_8);
        run.setContent(content.toFile());
      }
      LintRun.Outcome outcome = run.execute(context.getMetadataProvider(), context.getVariables());
      String report =
          LintReportWriter.render(
              LintReportFormat.JSON,
              outcome.getShown(),
              LintRun.toolVersion(),
              projectHome(context));
      Map<String, Object> result = new LinkedHashMap<>();
      if (outcome.isExcluded()) {
        // No findings would read as a file without problems.
        result.put(EXCLUDED, true);
      }
      result.putAll(
          HopJson.newMapper()
              .readValue(report, new TypeReference<LinkedHashMap<String, Object>>() {}));
      return result;
    } catch (LintConfigurationException e) {
      throw new HopException("The project's lint rules can't be read: " + e.getMessage(), e);
    } catch (HopException | IllegalArgumentException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("hop lint failed on " + target.getName() + ": " + e.getMessage(), e);
    } finally {
      if (content != null) {
        try {
          Files.deleteIfExists(content);
        } catch (IOException e) {
          context.getLog().logError("Could not delete " + content, e);
        }
      }
    }
  }

  /** What findings are reported relative to: the project home, as the agent names its files. */
  private static Path projectHome(IAgentToolContext context) {
    String home = context.getProjectHome();
    return Utils.isEmpty(home) ? null : new File(home).toPath().toAbsolutePath().normalize();
  }

  /** The project file as a local file: hop lint doesn't read other file systems. */
  private static File localFile(FileObject file, String path) {
    if (!"file".equals(file.getName().getScheme())) {
      throw new IllegalArgumentException(
          "hop lint lints projects on the local file system, not " + path);
    }
    return new File(HopVfs.getFilename(file));
  }

  static boolean isLintable(String path) {
    String lower = path.toLowerCase(Locale.ROOT);
    return lower.endsWith(".hpl")
        || lower.endsWith(".hwf")
        || HopMetadataFileLoader.isMetadataJsonFile("/" + path);
  }

  private static String text(Map<String, Object> arguments, String key) {
    Object value = arguments == null ? null : arguments.get(key);
    if (value == null) {
      return null;
    }
    if (!(value instanceof String text) || Utils.isEmpty(text.trim())) {
      throw new IllegalArgumentException(key + " must be a text that isn't empty");
    }
    return text.trim();
  }
}
