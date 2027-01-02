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

package org.apache.hop.mcp.serve;

import com.github.difflib.DiffUtils;
import com.github.difflib.UnifiedDiffUtils;
import com.github.difflib.patch.Patch;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.NameScope;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolFinding;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.validation.StaticChecker;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;

/**
 * The tools of the {@code propose} scope: work out a change to a pipeline or workflow of the active
 * project, or a new one, validate it and keep it as a {@link McpProposal}. Nothing is written to
 * the project.
 */
public final class McpProposeTools {
  public static final String PROPOSE_PIPELINE_CHANGE = "propose_pipeline_change";
  public static final String PROPOSE_WORKFLOW_CHANGE = "propose_workflow_change";
  public static final String GET_PROPOSAL = "get_proposal";
  public static final String LIST_PROPOSALS = "list_proposals";

  static final String TYPE_PIPELINE = "pipeline";
  static final String TYPE_WORKFLOW = "workflow";
  static final String TYPE_METADATA = "metadata";
  static final String PIPELINE_EXTENSION = ".hpl";
  static final String WORKFLOW_EXTENSION = ".hwf";

  private static final int DIFF_CONTEXT = 3;
  private static final String PATH = "path";
  private static final String CREATE = "create";
  private static final String EDITS = "edits";
  private static final String METADATA_TYPE = "metadataType";

  /** How to change a transform or action that has a secret, without writing over the secret. */
  static final String KEEP_SECRETS =
      "Leave that property out to keep the secret: configure_transform and configure_action"
          + " change only the properties they name, while replace_transform and replace_action"
          + " write every property.";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;

  /** The variables the checks run with: without secrets, see {@link McpRedactor#checkVariables}. */
  private final IVariables checkVariables;

  private final IHopMetadataProvider metadataProvider;
  private final McpRedactor redactor;
  private final McpProposals proposals;

  /**
   * get_transform, get_action and get_metadata_object: what a change of what there is starts from.
   */
  private final McpFileTools fileTools;

  /** get_execution_log: what a run logged can quote the settings these tools serve. */
  private final McpExecutionTools executionTools;

  /** Whose proposals these tools make, get and list; null for the one client over STDIO. */
  private final String owner;

  /**
   * The agent tools of the propose scope, served among these, and the writers of their proposals.
   */
  private final McpAgentTools agentTools;

  /** The name of the active project, as the agent tools get it; null if unknown. */
  private final String projectName;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that can't be proposed; null for
   *     none
   * @param variables the variables of the active project
   * @param metadataProvider the metadata of the active project
   * @param redactor what keeps secrets out
   * @param proposals where proposals are kept
   */
  public McpProposeTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor,
      McpProposals proposals) {
    this(
        projectHome,
        excludedFiles,
        variables,
        metadataProvider,
        redactor,
        proposals,
        null,
        McpAgentTools.own());
  }

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that can't be proposed; null for
   *     none
   * @param variables the variables of the active project
   * @param metadataProvider the metadata of the active project
   * @param redactor what keeps secrets out
   * @param proposals where proposals are kept
   * @param projectName the name of the active project, for the agent tools; null if unknown
   * @param agentTools the agent tools to serve: those of the propose scope are served among these
   */
  public McpProposeTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor,
      McpProposals proposals,
      String projectName,
      McpAgentTools agentTools) {
    this.projectName = projectName;
    this.agentTools = agentTools;
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.checkVariables = redactor.checkVariables(variables);
    this.metadataProvider = metadataProvider;
    this.redactor = redactor;
    this.proposals = proposals;
    this.fileTools =
        new McpFileTools(projectHome, excludedFiles, variables, metadataProvider, redactor);
    this.executionTools =
        new McpExecutionTools(projectHome, excludedFiles, variables, metadataProvider, redactor);
    this.owner = null;
  }

  private McpProposeTools(McpProposeTools tools, String owner) {
    this.projectHome = tools.projectHome;
    this.excludedFiles = tools.excludedFiles;
    this.variables = tools.variables;
    this.checkVariables = tools.checkVariables;
    this.metadataProvider = tools.metadataProvider;
    this.redactor = tools.redactor;
    this.proposals = tools.proposals;
    this.fileTools = tools.fileTools;
    this.executionTools = tools.executionTools;
    this.owner = owner;
    this.projectName = tools.projectName;
    this.agentTools = tools.agentTools;
  }

  /**
   * The same tools for one caller over HTTP: they keep the proposals it makes apart from those of
   * other callers.
   *
   * @param owner who calls, such as the subject of an access token
   */
  public McpProposeTools forOwner(String owner) {
    return new McpProposeTools(this, owner);
  }

  McpRedactor redactor() {
    return redactor;
  }

  McpProposals proposals() {
    return proposals;
  }

  String owner() {
    return owner;
  }

  IVariables variables() {
    return variables;
  }

  /** The variables to run checks with, see {@link McpRedactor#checkVariables}. */
  IVariables checkVariables() {
    return checkVariables;
  }

  IHopMetadataProvider metadataProvider() {
    return metadataProvider;
  }

  String projectHome() {
    return projectHome;
  }

  Pattern excludedFiles() {
    return excludedFiles;
  }

  McpAgentTools agentTools() {
    return agentTools;
  }

  /** What an agent tool of the propose scope gets for a call of this caller. */
  McpAgentToolContext agentContext(String toolId) {
    return new McpAgentToolContext(
        toolId,
        projectName,
        projectHome,
        excludedFiles,
        variables,
        redactor,
        metadataProvider,
        this);
  }

  /** The tools. */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            PROPOSE_PIPELINE_CHANGE,
            proposeDescription(TYPE_PIPELINE, PIPELINE_EXTENSION, "transform"),
            proposeSchema(true),
            McpTools.KEEPS_STATE,
            null,
            redactor,
            this::proposePipelineChange));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            PROPOSE_WORKFLOW_CHANGE,
            proposeDescription(TYPE_WORKFLOW, WORKFLOW_EXTENSION, "action"),
            proposeSchema(false),
            McpTools.KEEPS_STATE,
            null,
            redactor,
            this::proposeWorkflowChange));
    tools.addAll(
        agentTools.specifications(
            jsonMapper, AgentToolScope.PROPOSE, true, redactor, this::agentContext));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            GET_PROPOSAL,
            "Get a proposal by id: what propose_pipeline_change, propose_workflow_change,"
                + " propose_metadata_object or propose_metadata_change returned, and the whole"
                + " file as it will be.",
            """
            {"type": "object",
             "properties": {"id": {"type": "string", "description": "The id of the proposal"}},
             "required": ["id"]}
            """,
            McpTools.READ_ONLY,
            null,
            redactor,
            this::getProposal));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            LIST_PROPOSALS,
            "List the proposals this server keeps for you: id, type, path, whether it is a new file,"
                + " when it expires and how many errors the static checks found.",
            """
            {"type": "object", "properties": {}}
            """,
            McpTools.READ_ONLY,
            null,
            redactor,
            arguments -> listProposals()));
    tools.addAll(fileTools.specifications(jsonMapper));
    tools.add(executionTools.logSpecification(jsonMapper));
    return tools;
  }

  private static String proposeDescription(String type, String extension, String part) {
    return ("Propose a change to a %s of the active Hop project, or a new %s, as a list of edit"
            + " operations. The edits are checked and applied to a copy, the copy gets Hop's"
            + " static checks, and the server keeps the result as a proposal. Nothing is written"
            + " to the project. Returns the proposal id, a unified diff of the file as Hop saves"
            + " it, warnings about the edits and the findings of the static checks; 'isNew' marks"
            + " a finding the file doesn't have now. When an edit can't be applied, no proposal"
            + " is made and the error lists each such edit. The edits are applied in the order"
            + " given, except delete_hop: every delete_hop is applied first. Edits name a %s by"
            + " its name, a hop by"
            + " the %ss it connects; get_component_schema gives the property keys of a %s"
            + " plugin, lists included. The path is"
            + " relative to the"
            + " project home and ends in %s, as the 'path' property of a %s node. Edits that hold"
            + " [redacted] or [redacted, changed], as this server shows a secret, are refused:"
            + " leave such a property out of a configure edit, which changes only the properties"
            + " it names. get_%s shows the settings of an existing %s, as replace_%s takes them.")
        .formatted(type, type, part, part, part, extension, type, part, part, part);
  }

  private static String proposeSchema(boolean pipeline) {
    return """
        {"type": "object",
         "properties": {
           "path": {"type": "string",
             "description": "The file, relative to the project home, such as %s"},
           "create": {"type": "boolean",
             "description": "true to propose a new file that doesn't exist yet; false by default"},
           "edits": %s},
         "required": ["path", "edits"]}
        """
        .formatted(
            pipeline ? "load/orders" + PIPELINE_EXTENSION : "main" + WORKFLOW_EXTENSION,
            McpEdits.schema(pipeline));
  }

  Map<String, Object> proposePipelineChange(Map<String, Object> arguments) throws HopException {
    refusePlaceholders(arguments.get(EDITS));
    boolean create = McpTools.bool(arguments, CREATE, false);
    List<PipelineEdit> edits = McpEdits.pipelineEdits(arguments.get(EDITS));
    ProjectFile file = projectFile(McpTools.text(arguments, PATH), PIPELINE_EXTENSION, create);
    // Hashed before it is read: a change in between makes applying refuse, rather than overwrite it
    String baseHash = create ? null : hash(file);
    PipelineMeta pipelineMeta;
    if (create) {
      pipelineMeta = new PipelineMeta();
      pipelineMeta.setName(file.baseName());
    } else {
      try {
        pipelineMeta =
            new PipelineMeta(HopVfs.getFilename(file.file()), metadataProvider, variables);
      } catch (Exception e) {
        throw new HopException("Unable to read pipeline '" + file.path() + "'", e);
      }
    }
    List<String> warnings =
        warnings(PipelineEditor.check(pipelineMeta, edits, metadataProvider), arguments);
    String before = create ? "" : PipelineEditor.dryRun(pipelineMeta, List.of(), metadataProvider);
    String after = PipelineEditor.dryRun(pipelineMeta, edits, metadataProvider);
    PipelineMeta changed;
    try {
      changed =
          new PipelineMeta(
              XmlHandler.getSubNode(XmlHandler.loadXmlString(after), PipelineMeta.XML_TAG),
              metadataProvider);
    } catch (Exception e) {
      throw new HopException("Unable to read the changed pipeline back", e);
    }
    List<ICheckResult> now =
        create
            ? List.of()
            : StaticChecker.checkPipeline(pipelineMeta, checkVariables, metadataProvider);
    List<ICheckResult> then =
        StaticChecker.checkPipeline(changed, checkVariables, metadataProvider);
    return propose(
        TYPE_PIPELINE, file, create, baseHash, before, after, warnings, findings(now, then));
  }

  Map<String, Object> proposeWorkflowChange(Map<String, Object> arguments) throws HopException {
    refusePlaceholders(arguments.get(EDITS));
    boolean create = McpTools.bool(arguments, CREATE, false);
    List<WorkflowEdit> edits = McpEdits.workflowEdits(arguments.get(EDITS));
    ProjectFile file = projectFile(McpTools.text(arguments, PATH), WORKFLOW_EXTENSION, create);
    String baseHash = create ? null : hash(file);
    WorkflowMeta workflowMeta;
    if (create) {
      workflowMeta = new WorkflowMeta();
      workflowMeta.setName(file.baseName());
    } else {
      try {
        workflowMeta =
            new WorkflowMeta(variables, HopVfs.getFilename(file.file()), metadataProvider);
      } catch (Exception e) {
        throw new HopException("Unable to read workflow '" + file.path() + "'", e);
      }
    }
    List<String> warnings =
        warnings(WorkflowEditor.check(workflowMeta, edits, metadataProvider), arguments);
    String before =
        create ? "" : WorkflowEditor.dryRun(workflowMeta, List.of(), metadataProvider, variables);
    String after = WorkflowEditor.dryRun(workflowMeta, edits, metadataProvider, variables);
    WorkflowMeta changed;
    try {
      changed =
          new WorkflowMeta(
              XmlHandler.getSubNode(XmlHandler.loadXmlString(after), WorkflowMeta.XML_TAG),
              metadataProvider,
              variables);
    } catch (Exception e) {
      throw new HopException("Unable to read the changed workflow back", e);
    }
    List<ICheckResult> now =
        create
            ? List.of()
            : StaticChecker.checkWorkflow(workflowMeta, checkVariables, metadataProvider);
    List<ICheckResult> then =
        StaticChecker.checkWorkflow(changed, checkVariables, metadataProvider);
    return propose(
        TYPE_WORKFLOW, file, create, baseHash, before, after, warnings, findings(now, then));
  }

  Map<String, Object> getProposal(Map<String, Object> arguments) throws HopException {
    String id = McpTools.text(arguments, "id");
    McpProposal proposal = proposals.get(owner, id);
    if (proposal == null) {
      throw new HopException("There is no proposal with id '" + id + "'; it may have expired");
    }
    return served(proposal, true);
  }

  Map<String, Object> listProposals() {
    List<Map<String, Object>> served = new ArrayList<>();
    for (McpProposal proposal : proposals.list(owner)) {
      Map<String, Object> summary = new LinkedHashMap<>();
      summary.put("id", proposal.id());
      summary.put("type", proposal.type());
      if (proposal.metadataType() != null) {
        summary.put(METADATA_TYPE, proposal.metadataType());
      }
      summary.put(PATH, proposal.path());
      summary.put(CREATE, proposal.create());
      summary.put("expires", proposal.expires().toString());
      summary.put(
          "errors", proposal.findings().stream().filter(f -> "error".equals(f.severity())).count());
      served.add(summary);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("proposals", served);
    return result;
  }

  private Map<String, Object> propose(
      String type,
      ProjectFile file,
      boolean create,
      String baseHash,
      String before,
      String after,
      List<String> warnings,
      List<McpProposal.Finding> findings)
      throws HopException {
    // Passwords compared as Hop's own encoder writes them: some encoders write them anew each time
    String comparableBefore = redactor.comparable(before);
    String comparableAfter = redactor.comparable(after);
    if (!create && comparableBefore.equals(comparableAfter)) {
      throw new HopException("The edits don't change " + type + " '" + file.path() + "'");
    }
    // The edits were checked before they were read; this also sees a placeholder they spell in
    // another way, such as with XML character references
    if (redactor.placeholders(after) > redactor.placeholders(before)) {
      throw new IllegalArgumentException(
          "No proposal was made: the edits write "
              + McpRedactor.REDACTED
              + ", which this server shows in place of a secret, into "
              + type
              + " '"
              + file.path()
              + "'. "
              + KEEP_SECRETS);
    }
    String diff = diff(file.path(), create, comparableBefore, comparableAfter);
    McpProposal proposal =
        proposals.add(
            owner,
            stamp ->
                new McpProposal(
                    stamp.id(),
                    type,
                    file.path(),
                    create,
                    baseHash,
                    after,
                    diff,
                    warnings,
                    findings,
                    stamp.created(),
                    stamp.expires()));
    return served(proposal, false);
  }

  /**
   * Keep a change an agent tool worked out as a proposal of this caller.
   *
   * @return the proposal as this server shows it
   */
  Map<String, Object> proposeAgentChange(String toolId, AgentToolChange change)
      throws HopException {
    if (change == null || StringUtils.isBlank(change.type()) || change.content() == null) {
      throw new HopException(
          "Agent tool '" + toolId + "' proposed a change without type or content");
    }
    // The same rules as for the files this server proposes itself
    ProjectFile file = projectFile(projectHome, excludedFiles, variables, change.path(), null);
    int before = change.create() ? 0 : redactor.placeholders(read(file));
    if (redactor.placeholders(change.content()) > before) {
      throw new IllegalArgumentException(
          "No proposal was made: the change writes "
              + McpRedactor.REDACTED
              + ", which this server shows in place of a secret, into '"
              + file.path()
              + "'");
    }
    List<String> warnings = new ArrayList<>();
    for (String warning : change.warnings()) {
      warnings.add(redactor.redactXml(warning));
    }
    List<McpProposal.Finding> findings = new ArrayList<>();
    for (AgentToolFinding finding : change.findings()) {
      findings.add(
          new McpProposal.Finding(
              finding.severity(),
              finding.code(),
              finding.source(),
              redactor.redactXml(finding.message()),
              finding.isNew()));
    }
    McpProposal proposal =
        proposals.add(
            owner,
            stamp ->
                new McpProposal(
                    stamp.id(),
                    change.type(),
                    change.metadataType(),
                    file.path(),
                    change.create(),
                    change.baseHash(),
                    change.content(),
                    change.diff() == null ? "" : change.diff(),
                    warnings,
                    findings,
                    stamp.created(),
                    stamp.expires(),
                    toolId,
                    change.format()));
    return served(proposal, false);
  }

  /** A proposal of this caller as an agent tool gets it, or null. */
  AgentToolProposal agentProposal(String id) {
    McpProposal proposal = id == null ? null : proposals.get(owner, id);
    if (proposal == null) {
      return null;
    }
    List<AgentToolFinding> findings = new ArrayList<>();
    for (McpProposal.Finding finding : proposal.findings()) {
      findings.add(
          new AgentToolFinding(
              finding.severity(),
              finding.code(),
              finding.source(),
              finding.message(),
              finding.isNew()));
    }
    return new AgentToolProposal(
        proposal.id(),
        proposal.toolId(),
        new AgentToolChange(
            proposal.type(),
            proposal.metadataType(),
            proposal.path(),
            proposal.create(),
            proposal.baseHash(),
            proposal.format(),
            proposal.content(),
            proposal.diff(),
            proposal.warnings(),
            findings),
        proposal.created(),
        proposal.expires());
  }

  /** A proposal as this server shows it: redacted, with or without the whole file. */
  Map<String, Object> served(McpProposal proposal, boolean withFile) {
    boolean metadata = TYPE_METADATA.equals(proposal.type());
    boolean json = proposal.format() == AgentToolChange.Format.JSON;
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("id", proposal.id());
    result.put("type", proposal.type());
    if (metadata || proposal.metadataType() != null) {
      result.put(METADATA_TYPE, proposal.metadataType());
    }
    result.put(PATH, proposal.path());
    result.put(CREATE, proposal.create());
    result.put("expires", proposal.expires().toString());
    if (!proposal.warnings().isEmpty()) {
      result.put("warnings", proposal.warnings());
    }
    List<Map<String, Object>> findings = new ArrayList<>();
    for (McpProposal.Finding finding : proposal.findings()) {
      Map<String, Object> served = new LinkedHashMap<>();
      served.put("severity", finding.severity());
      if (finding.code() != null) {
        served.put("code", finding.code());
      }
      if (finding.source() != null) {
        served.put("source", finding.source());
      }
      served.put("message", finding.message());
      served.put("isNew", finding.isNew());
      findings.add(served);
    }
    result.put("findings", findings);
    if (json) {
      // The passwords of the type, whatever they are called: the file can hold those it had
      Predicate<String> secretKeys =
          proposal.metadataType() == null
              ? key -> false
              : McpMetadataTools.secretKeys(metadataProvider, proposal.metadataType());
      result.put("diff", redactor.redactJsonDiff(proposal.diff(), secretKeys));
      if (withFile) {
        result.put("file", redactor.redactJson(proposal.content(), secretKeys));
      }
    } else {
      result.put("diff", redactor.redactDiff(proposal.diff()));
      if (withFile) {
        result.put("file", redactor.redactXml(proposal.content()));
      }
    }
    return result;
  }

  /**
   * The warnings of a batch that can be applied. When an edit is blocked, no proposal is made: the
   * error names every blocked edit.
   */
  private List<String> warnings(List<EditCheck> checks, Map<String, Object> arguments) {
    List<?> objects = (List<?>) arguments.get(EDITS);
    List<String> blocked = new ArrayList<>();
    List<String> warnings = new ArrayList<>();
    for (int i = 0; i < checks.size(); i++) {
      EditCheck check = checks.get(i);
      String edit = McpEdits.describe(i, ((Map<?, ?>) objects.get(i)).get(McpEdits.OP));
      if (check.blocked()) {
        String note = McpEdits.orderNote(objects, i);
        blocked.add(
            edit
                + ": "
                + redactor.redactXml(check.message())
                + (note == null ? "" : " (" + note + ")"));
      } else if (check.isWarning()) {
        warnings.add(edit + ": " + redactor.redactXml(check.message()));
      }
    }
    if (!blocked.isEmpty()) {
      throw new IllegalArgumentException(
          "No proposal was made: these edits can't be applied\n" + String.join("\n", blocked));
    }
    return warnings;
  }

  /** The warnings and errors of the changed file, each marked new when the file now lacks it. */
  List<McpProposal.Finding> findings(List<ICheckResult> now, List<ICheckResult> then) {
    Set<McpProposal.Finding> existing = new HashSet<>();
    for (ICheckResult remark : now) {
      McpProposal.Finding finding = finding(remark, false);
      if (finding != null) {
        existing.add(finding);
      }
    }
    List<McpProposal.Finding> findings = new ArrayList<>();
    for (ICheckResult remark : then) {
      McpProposal.Finding finding = finding(remark, false);
      if (finding != null) {
        findings.add(
            existing.contains(finding)
                ? finding
                : new McpProposal.Finding(
                    finding.severity(), finding.code(), finding.source(), finding.message(), true));
      }
    }
    return findings;
  }

  private McpProposal.Finding finding(ICheckResult remark, boolean isNew) {
    String severity =
        switch (remark.getType()) {
          case ICheckResult.TYPE_RESULT_ERROR -> "error";
          case ICheckResult.TYPE_RESULT_WARNING -> "warning";
          default -> null;
        };
    if (severity == null) {
      return null;
    }
    return new McpProposal.Finding(
        severity,
        StringUtils.trimToNull(remark.getErrorCode()),
        remark.getSourceInfo() == null ? null : remark.getSourceInfo().getName(),
        redactor.redactXml(StringUtils.strip(remark.getText())),
        isNew);
  }

  /** A unified diff, with paths as git shows them. */
  static String diff(String path, boolean create, String before, String after) {
    List<String> original = before.isEmpty() ? List.of() : before.lines().toList();
    List<String> revised = after.lines().toList();
    Patch<String> patch = DiffUtils.diff(original, revised);
    List<String> lines =
        UnifiedDiffUtils.generateUnifiedDiff(
            create ? "/dev/null" : "a/" + path, "b/" + path, original, patch, DIFF_CONTEXT);
    return String.join("\n", lines) + "\n";
  }

  /**
   * Refuses edits that hold what this server shows in place of a value, before they are read. A
   * check of the changed file comes too late for a password property: Hop encodes it once it is
   * set, and the placeholder no longer shows.
   */
  static void refusePlaceholders(Object edits) {
    if (!(edits instanceof List<?> list)) {
      // Reading the edits reports this
      return;
    }
    for (int i = 0; i < list.size(); i++) {
      Object edit = list.get(i);
      if (holdsPlaceholder(edit)) {
        throw new IllegalArgumentException(
            "No proposal was made: "
                + McpEdits.describe(i, edit instanceof Map<?, ?> map ? map.get(McpEdits.OP) : null)
                + " holds "
                + McpRedactor.REDACTED
                + " or "
                + McpRedactor.REDACTED_CHANGED
                + ", which this server shows in place of a secret. "
                + KEEP_SECRETS);
      }
    }
  }

  /** Whether a value, or any text in it, holds what this server shows in place of a secret. */
  static boolean holdsPlaceholder(Object value) {
    if (value instanceof String text) {
      return McpRedactor.holdsPlaceholder(text);
    }
    if (value instanceof Map<?, ?> map) {
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (holdsPlaceholder(entry.getKey()) || holdsPlaceholder(entry.getValue())) {
          return true;
        }
      }
    }
    if (value instanceof Collection<?> values) {
      for (Object element : values) {
        if (holdsPlaceholder(element)) {
          return true;
        }
      }
    }
    return false;
  }

  /** The file as it is now, as text. */
  static String read(ProjectFile file) throws HopException {
    try (InputStream input = HopVfs.getInputStream(file.file())) {
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    } catch (Exception e) {
      throw new HopException("Unable to read '" + file.path() + "'", e);
    }
  }

  static String hash(ProjectFile file) throws HopException {
    try (InputStream input = HopVfs.getInputStream(file.file())) {
      return DigestUtils.sha256Hex(input);
    } catch (Exception e) {
      throw new HopException("Unable to read '" + file.path() + "'", e);
    }
  }

  /**
   * A pipeline or workflow file of the project, by its path relative to the project home. The path
   * may not leave the project home, name a hidden file or folder, or name an excluded file.
   */
  ProjectFile projectFile(String path, String extension, boolean create) throws HopException {
    ProjectFile file = projectFile(projectHome, excludedFiles, variables, path, extension);
    boolean exists;
    try {
      exists = create ? file.file().exists() : file.file().isFile();
    } catch (Exception e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
    if (create && exists) {
      throw new IllegalArgumentException(
          "'" + file.path() + "' already exists: propose a change to it without 'create'");
    }
    if (!create && !exists) {
      throw new IllegalArgumentException(
          "'" + file.path() + "' doesn't exist: to propose a new file, pass 'create' true");
    }
    return file;
  }

  /**
   * A pipeline or workflow file of a project, by its path relative to the project home, whether it
   * exists or not. The path may not leave the project home, name a hidden file or folder, or name
   * an excluded file: one that the excluded files match, ignoring case.
   *
   * @param projectHome the home folder of the project
   * @param excludedFiles the files, relative to the project home, that can't be named; null for
   *     none
   * @param variables to find the project home with
   * @param path the path, relative to the project home
   * @param extension what the path ends in: {@link #PIPELINE_EXTENSION} or {@link
   *     #WORKFLOW_EXTENSION}; null for a file of any kind
   */
  static ProjectFile projectFile(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      String path,
      String extension)
      throws HopException {
    String relative = path.trim().replace('\\', '/');
    if (relative.startsWith("/")
        || relative.contains(":")
        || relative.contains("${")
        || relative.endsWith("/")) {
      throw new IllegalArgumentException(
          "'"
              + path
              + "' is not a path relative to the project home, such as sub/file"
              + StringUtils.defaultString(extension));
    }
    for (String segment : relative.split("/")) {
      if (segment.isEmpty() || segment.startsWith(".")) {
        throw new IllegalArgumentException(
            "'" + path + "' may not name a hidden file or folder, or leave the project home");
      }
    }
    if (extension != null && !Strings.CI.endsWith(relative, extension)) {
      throw new IllegalArgumentException(
          "The path of a "
              + (PIPELINE_EXTENSION.equals(extension) ? TYPE_PIPELINE : TYPE_WORKFLOW)
              + " ends in "
              + extension);
    }
    if (McpConfiguration.isExcluded(excludedFiles, relative)) {
      throw new IllegalArgumentException("'" + relative + "' is excluded by the MCP configuration");
    }
    try {
      FileObject home = HopVfs.getFileObject(projectHome, variables);
      return new ProjectFile(relative, home.resolveFile(relative, NameScope.DESCENDENT));
    } catch (Exception e) {
      throw new HopException("Unable to find '" + relative + "' in the project home", e);
    }
  }

  /** A file of the project and its path relative to the project home. */
  record ProjectFile(String path, FileObject file) {
    String baseName() {
      String name = file.getName().getBaseName();
      int dot = name.lastIndexOf('.');
      return dot > 0 ? name.substring(0, dot) : name;
    }
  }
}
