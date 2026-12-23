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
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
 * afterwards, and the log tells who applied or rejected which proposal to which file.
 */
public final class McpApplyTools {
  public static final String APPLY_PROPOSAL = "apply_proposal";
  public static final String REJECT_PROPOSAL = "reject_proposal";

  private static final String ID = "id";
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
   * @param log where every applied or rejected proposal is logged
   */
  public McpApplyTools(McpProposeTools proposeTools, ILogChannel log) {
    this.proposeTools = proposeTools;
    this.log = log;
  }

  /**
   * The same tools for one caller over HTTP: they apply or reject only the proposals it made.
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
                + " now: propose the change again then. An applied proposal is forgotten.",
            ID_SCHEMA,
            McpTools.WRITES_PROJECT,
            // One apply at a time, so a proposal is written once and the file is checked right
            // before it is written
            proposeTools.proposals(),
            proposeTools.redactor(),
            this::applyProposal));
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
    String owner = proposeTools.owner();
    McpProposal proposal = proposeTools.proposals().get(owner, id);
    if (proposal == null) {
      throw new HopException(noProposal(id));
    }
    if (McpProposeTools.TYPE_METADATA.equals(proposal.type())) {
      return applyMetadataObject(owner, proposal);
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
    write(file, proposal.content(), pipeline, proposal.create());
    proposeTools.proposals().remove(owner, id);
    log.logBasic(
        "Applied proposal "
            + id
            + by(owner)
            + (proposal.create() ? ": created " : ": changed ")
            + proposal.type()
            + " '"
            + proposal.path()
            + "'");
    return answer(proposal, "applied");
  }

  /** Save a new metadata object, once no object of that name exists. */
  private Map<String, Object> applyMetadataObject(String owner, McpProposal proposal)
      throws HopException {
    if (proposeTools.redactor().placeholders(proposal.content()) > 0) {
      throw new IllegalArgumentException(
          notApplied(proposal.id())
              + "it writes "
              + McpRedactor.REDACTED
              + " in place of a secret. Propose the object again.");
    }
    McpMetadataTools.apply(proposal, proposeTools);
    proposeTools.proposals().remove(owner, proposal.id());
    log.logBasic(
        "Applied proposal "
            + proposal.id()
            + by(owner)
            + ": created "
            + proposal.metadataType()
            + " object '"
            + proposal.path()
            + "'");
    return answer(proposal, "applied");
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

  private static Map<String, Object> answer(McpProposal proposal, String what) {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(ID, proposal.id());
    result.put(what, true);
    result.put("type", proposal.type());
    if (proposal.metadataType() != null) {
      result.put("metadataType", proposal.metadataType());
    }
    result.put("path", proposal.path());
    result.put("create", proposal.create());
    return result;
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
