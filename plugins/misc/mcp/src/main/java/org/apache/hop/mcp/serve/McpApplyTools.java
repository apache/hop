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

package org.apache.hop.mcp.serve;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.w3c.dom.Node;

/**
 * The tools of the {@code apply} scope: write a proposal of the propose tools to the project, or
 * reject it. A proposal is applied only when its file is still as it was when the proposal was
 * made, and a new file only when it still doesn't exist. Either way the proposal is forgotten
 * afterwards. An applied one can be undone for a while, when its file is still as it was applied.
 * The log tells who applied, rejected or undid which proposal to which file.
 */
public final class McpApplyTools {
  public static final String APPLY_PROPOSAL = "apply_proposal";
  public static final String REJECT_PROPOSAL = "reject_proposal";
  public static final String UNDO_PROPOSAL = "undo_proposal";

  private static final String ID = "id";
  private static final String UNDO_UNTIL = "undoUntil";
  private static final String ID_SCHEMA =
      """
      {"type": "object",
       "properties": {"id": {"type": "string", "description": "The id of the proposal"}},
       "required": ["id"]}
      """;

  private final McpProposeTools proposeTools;
  private final ILogChannel log;

  /**
   * @param proposeTools the tools whose proposals these tools apply or reject
   * @param log where every applied, rejected or undone proposal is logged
   */
  public McpApplyTools(McpProposeTools proposeTools, ILogChannel log) {
    this.proposeTools = proposeTools;
    this.log = log;
  }

  /**
   * The same tools for one caller over HTTP: they apply, reject or undo only the proposals it made.
   *
   * @param owner who calls, such as the subject of an access token
   */
  public McpApplyTools forOwner(String owner) {
    return new McpApplyTools(proposeTools.forOwner(owner), log);
  }

  /** The tools. */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            APPLY_PROPOSAL,
            "Apply a proposal: write the file get_proposal shows to the active Hop project, as Hop"
                + " GUI saves it: a pipeline, a workflow or a new metadata object. Call it only"
                + " once the person agreed to the change. It is refused when the file changed since"
                + " the proposal was made, or, for a new file or metadata object, when it exists by"
                + " now: propose the change again then. An applied proposal is forgotten, but"
                + " undo_proposal undoes it until the time in undoUntil, while this server runs:"
                + " one your client started ends with your session.",
            ID_SCHEMA,
            McpTools.WRITES_PROJECT,
            // Locked in applyProposal: one apply at a time, so a proposal is written once and the
            // file is checked right before it is written
            null,
            proposeTools.redactor(),
            this::applyProposal));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            UNDO_PROPOSAL,
            "Undo a proposal that was applied: put its file back as it was before, or remove the"
                + " file when the proposal created it. Call it only when the person asks for it. It"
                + " is refused when the file changed since the proposal was applied. Of several"
                + " proposals for a file, undo the last one first.",
            ID_SCHEMA,
            McpTools.WRITES_PROJECT,
            // Locked in undoProposal, as applyProposal is
            null,
            proposeTools.redactor(),
            this::undoProposal));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            REJECT_PROPOSAL,
            "Reject a proposal, such as one the person turned down: the server forgets it and"
                + " writes nothing.",
            ID_SCHEMA,
            McpTools.KEEPS_STATE,
            null,
            proposeTools.redactor(),
            this::rejectProposal));
    return tools;
  }

  Map<String, Object> applyProposal(Map<String, Object> arguments) throws HopException {
    String id = McpTools.text(arguments, ID);
    McpProposals proposals = proposeTools.proposals();
    McpProposal found = proposals.get(proposeTools.owner(), id);
    IAgentTool tool =
        found == null || found.toolId() == null
            ? null
            : proposeTools.agentTools().tool(found.toolId());
    if (tool == null) {
      synchronized (proposals) {
        return applyLocked(id);
      }
    }
    // The tool first, as a call of the tool locks it before it adds a proposal
    synchronized (tool) {
      synchronized (proposals) {
        return applyLocked(id);
      }
    }
  }

  private Map<String, Object> applyLocked(String id) throws HopException {
    String owner = proposeTools.owner();
    McpProposal proposal = proposeTools.proposals().get(owner, id);
    if (proposal == null) {
      throw new HopException(noProposal(id));
    }
    if (proposal.toolId() != null) {
      return applyAgentToolProposal(owner, proposal);
    }
    boolean pipeline = McpProposeTools.TYPE_PIPELINE.equals(proposal.type());
    McpProposeTools.ProjectFile file;
    try {
      file =
          proposeTools.projectFile(
              proposal.path(),
              pipeline ? McpProposeTools.PIPELINE_EXTENSION : McpProposeTools.WORKFLOW_EXTENSION,
              proposal.create());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(notApplied(id) + e.getMessage(), e);
    }
    if (!proposal.create() && !McpProposeTools.hash(file).equals(proposal.baseHash())) {
      throw new IllegalArgumentException(
          notApplied(id)
              + "'"
              + proposal.path()
              + "' changed since the proposal was made. Propose the change again.");
    }
    // Encoded passwords decoded: a placeholder in a password property only shows that way
    String current = proposal.create() ? "" : McpProposeTools.read(file);
    McpRedactor redactor = proposeTools.redactor();
    if (redactor.placeholders(proposal.content()) > redactor.placeholders(current)) {
      throw new IllegalArgumentException(
          notApplied(id)
              + "it writes "
              + McpRedactor.REDACTED
              + " in place of a secret. Propose the change again. "
              + McpProposeTools.KEEP_SECRETS);
    }
    byte[] before = proposal.create() ? null : McpProposeTools.bytes(file);
    write(file, proposal.content(), pipeline, proposal.create());
    Instant undoUntil = keepUndo(owner, proposal, before);
    log.logBasic(
        "Applied proposal "
            + id
            + by(owner)
            + (proposal.create() ? ": created " : ": changed ")
            + proposal.type()
            + " '"
            + proposal.path()
            + "'");
    return appliedAnswer(proposal, undoUntil);
  }

  /**
   * Forget an applied proposal, and keep what undoes it.
   *
   * @param before the file as it was, or null when there was none
   * @return until when it can be undone; null when it can't be, such as when the tool that applied
   *     it wrote another file
   */
  private Instant keepUndo(String owner, McpProposal proposal, byte[] before) {
    McpProposals proposals = proposeTools.proposals();
    try {
      McpProposeTools.ProjectFile file = projectFile(proposal.path());
      file.file().refresh();
      if (file.file().exists() && !Arrays.equals(before, McpProposeTools.bytes(file))) {
        return proposals.applied(owner, proposal, before, McpProposeTools.hash(file));
      }
    } catch (HopException | FileSystemException | IllegalArgumentException e) {
      log.logError("Proposal " + proposal.id() + by(owner) + " is applied, but can't be undone", e);
    }
    proposals.remove(owner, proposal.id());
    return null;
  }

  /** A file of the project, whatever it holds. */
  private McpProposeTools.ProjectFile projectFile(String path) throws HopException {
    return McpProposeTools.projectFile(
        proposeTools.projectHome(),
        proposeTools.excludedFiles(),
        proposeTools.variables(),
        path,
        null);
  }

  /** Have the agent tool that made a proposal write it. */
  private Map<String, Object> applyAgentToolProposal(String owner, McpProposal proposal)
      throws HopException {
    IAgentTool tool = proposeTools.agentTools().tool(proposal.toolId());
    if (tool == null) {
      throw new IllegalArgumentException(
          notApplied(proposal.id())
              + "agent tool '"
              + proposal.toolId()
              + "', which made it, is not served");
    }
    byte[] before = bytesBefore(proposal);
    String current = proposal.create() ? "" : new String(before, StandardCharsets.UTF_8);
    McpRedactor redactor = proposeTools.redactor();
    if (redactor.placeholders(proposal.content()) > redactor.placeholders(current)) {
      throw new IllegalArgumentException(
          notApplied(proposal.id())
              + "it writes "
              + McpRedactor.REDACTED
              + " in place of a secret. Propose "
              + (proposal.metadataType() == null ? "the change" : "the object")
              + " again.");
    }
    IAgentToolContext context = proposeTools.agentContext(proposal.toolId());
    tool.apply(context.getProposal(proposal.id()), context);
    Instant undoUntil = keepUndo(owner, proposal, before);
    log.logBasic(
        "Applied proposal "
            + proposal.id()
            + by(owner)
            + (proposal.create() ? ": created " : ": changed ")
            + kind(proposal.type(), proposal.metadataType())
            + " '"
            + proposal.path()
            + "'");
    return appliedAnswer(proposal, undoUntil);
  }

  /**
   * The file of a proposal before a tool applies it, or null when there is none. Someone else can
   * have created the file that the proposal was going to.
   */
  private byte[] bytesBefore(McpProposal proposal) throws HopException {
    try {
      McpProposeTools.ProjectFile file = projectFile(proposal.path());
      file.file().refresh();
      return proposal.create() && !file.file().exists() ? null : McpProposeTools.bytes(file);
    } catch (FileSystemException e) {
      throw new HopException("Unable to read '" + proposal.path() + "'", e);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(notApplied(proposal.id()) + e.getMessage(), e);
    }
  }

  Map<String, Object> undoProposal(Map<String, Object> arguments) throws HopException {
    String id = McpTools.text(arguments, ID);
    McpProposals proposals = proposeTools.proposals();
    synchronized (proposals) {
      return undoLocked(id, proposals);
    }
  }

  private Map<String, Object> undoLocked(String id, McpProposals proposals) throws HopException {
    String owner = proposeTools.owner();
    McpProposals.Applied applied = proposals.getApplied(owner, id);
    if (applied == null) {
      throw new HopException(
          "There is no applied proposal with id '"
              + id
              + "' to undo; it may have been undone, or applied too long ago or in another"
              + " session");
    }
    McpProposeTools.ProjectFile file = projectFile(applied.path());
    boolean created = applied.before() == null;
    try {
      file.file().refresh();
      if (!file.file().exists() || !McpProposeTools.hash(file).equals(applied.hash())) {
        throw new IllegalArgumentException(
            "Proposal '"
                + id
                + "' was not undone: '"
                + applied.path()
                + "' changed since it was applied. Undo a later proposal for it first, or propose"
                + " another change.");
      }
      if (created) {
        file.file().delete();
      } else {
        try (OutputStream out = HopVfs.getOutputStream(file.file(), false)) {
          out.write(applied.before());
        }
      }
    } catch (IOException e) {
      throw new HopException("Unable to put '" + applied.path() + "' back as it was", e);
    }
    proposals.removeApplied(id);
    log.logBasic(
        "Undid proposal "
            + id
            + by(owner)
            + (created ? ": removed " : ": put back ")
            + kind(applied.type(), applied.metadataType())
            + " '"
            + applied.path()
            + "'");
    return answer(id, "undone", applied.type(), applied.metadataType(), applied.path(), created);
  }

  Map<String, Object> rejectProposal(Map<String, Object> arguments) throws HopException {
    String id = McpTools.text(arguments, ID);
    String owner = proposeTools.owner();
    McpProposal proposal = proposeTools.proposals().remove(owner, id);
    if (proposal == null) {
      throw new HopException(noProposal(id));
    }
    log.logBasic(
        "Rejected proposal "
            + id
            + by(owner)
            + " for "
            + proposal.type()
            + " '"
            + proposal.path()
            + "'");
    return answer(proposal, "rejected");
  }

  /**
   * Write the file as Hop GUI saves it: with the XML header and the license header of the project,
   * and the time, user and Hop version of the change recorded.
   */
  private void write(
      McpProposeTools.ProjectFile file, String proposedXml, boolean pipeline, boolean create)
      throws HopException {
    IVariables variables = proposeTools.variables();
    IHopMetadataProvider metadataProvider = proposeTools.metadataProvider();
    String filename = HopVfs.getFilename(file.file());
    String hopVersion = Const.NVL(Const.getHopVersion(), "");
    String xml;
    try {
      Node document = XmlHandler.loadXmlString(proposedXml);
      if (pipeline) {
        PipelineMeta pipelineMeta =
            new PipelineMeta(
                XmlHandler.getSubNode(document, PipelineMeta.XML_TAG), metadataProvider);
        pipelineMeta.setFilename(filename);
        if (create) {
          pipelineMeta.stampCreated();
          pipelineMeta.setCreatedHopVersion(hopVersion);
        }
        pipelineMeta.stampModified();
        pipelineMeta.setModifiedHopVersion(hopVersion);
        xml = pipelineMeta.getXml(variables);
      } else {
        WorkflowMeta workflowMeta =
            new WorkflowMeta(
                XmlHandler.getSubNode(document, WorkflowMeta.XML_TAG), metadataProvider, variables);
        workflowMeta.setFilename(filename);
        if (create) {
          workflowMeta.stampCreated();
          workflowMeta.setCreatedHopVersion(hopVersion);
        }
        workflowMeta.stampModified();
        workflowMeta.setModifiedHopVersion(hopVersion);
        xml = workflowMeta.getXml(variables);
      }
    } catch (Exception e) {
      throw new HopException("Unable to read the proposed file back", e);
    }
    try {
      if (create) {
        // A new file may be proposed in a folder that doesn't exist yet
        file.file().getParent().createFolder();
      }
    } catch (IOException e) {
      throw new HopException("Unable to create the folder of '" + file.path() + "'", e);
    }
    try (OutputStream out = HopVfs.getOutputStream(file.file(), false)) {
      out.write(XmlHandler.getXmlHeader(Const.UTF_8).getBytes(StandardCharsets.UTF_8));
      out.write(xml.getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new HopException("Unable to write '" + file.path() + "'", e);
    }
  }

  private static Map<String, Object> appliedAnswer(McpProposal proposal, Instant undoUntil) {
    Map<String, Object> result = answer(proposal, "applied");
    if (undoUntil != null) {
      result.put(UNDO_UNTIL, undoUntil.toString());
    }
    return result;
  }

  private static Map<String, Object> answer(McpProposal proposal, String what) {
    return answer(
        proposal.id(),
        what,
        proposal.type(),
        proposal.metadataType(),
        proposal.path(),
        proposal.create());
  }

  private static Map<String, Object> answer(
      String id, String what, String type, String metadataType, String path, boolean create) {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(ID, id);
    result.put(what, true);
    result.put("type", type);
    if (metadataType != null) {
      result.put("metadataType", metadataType);
    }
    result.put("path", path);
    result.put("create", create);
    return result;
  }

  /** What the log calls the file of a proposal. */
  private static String kind(String type, String metadataType) {
    return metadataType == null ? type : metadataType + " object";
  }

  private static String by(String owner) {
    return owner == null ? "" : " of " + owner;
  }

  private static String noProposal(String id) {
    return "There is no proposal with id '"
        + id
        + "'; it may have expired, or been applied or"
        + " rejected";
  }

  static String notApplied(String id) {
    return "Proposal '" + id + "' was not applied: ";
  }
}
