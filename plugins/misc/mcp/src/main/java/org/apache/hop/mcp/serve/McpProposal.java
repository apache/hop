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

import java.time.Instant;
import java.util.List;
import org.apache.hop.agent.AgentToolChange;

/**
 * A change to one pipeline, workflow or metadata object, or a new one, that the propose tools
 * worked out and validated, without writing it to the project.
 *
 * @param id what a client names the proposal by
 * @param type {@code pipeline}, {@code workflow} or {@code metadata}
 * @param metadataType the key of the metadata type of a metadata object, such as {@code rdbms};
 *     null for a pipeline or workflow
 * @param path the file, relative to the project home
 * @param create true for a new file
 * @param baseHash the SHA-256 of the file as it was read, so that applying the proposal can tell
 *     the file changed since; null for a new file
 * @param content the file as it will be: XML for a pipeline or workflow, JSON for a metadata object
 * @param diff a unified diff of the file as Hop saves it, before and after the change
 * @param warnings what checking the edits had to say, by edit
 * @param findings what the static checks find in the file as it will be
 * @param created when the proposal was made
 * @param expires when it is forgotten
 * @param toolId the agent tool that made it and writes it when it is applied, such as {@code
 *     propose_metadata_object}; null for a change to a pipeline or workflow, which this server
 *     writes itself
 * @param format how the content is written, which it is redacted by when it is served
 */
public record McpProposal(
    String id,
    String type,
    String metadataType,
    String path,
    boolean create,
    String baseHash,
    String content,
    String diff,
    List<String> warnings,
    List<Finding> findings,
    Instant created,
    Instant expires,
    String toolId,
    AgentToolChange.Format format) {

  public McpProposal {
    warnings = warnings == null ? List.of() : List.copyOf(warnings);
    findings = findings == null ? List.of() : List.copyOf(findings);
    if (format == null) {
      format =
          McpProposeTools.TYPE_METADATA.equals(type)
              ? AgentToolChange.Format.JSON
              : AgentToolChange.Format.XML;
    }
  }

  /**
   * A change to a pipeline or workflow, or a new metadata object of {@code
   * propose_metadata_object}.
   */
  public McpProposal(
      String id,
      String type,
      String metadataType,
      String path,
      boolean create,
      String baseHash,
      String content,
      String diff,
      List<String> warnings,
      List<Finding> findings,
      Instant created,
      Instant expires) {
    this(
        id,
        type,
        metadataType,
        path,
        create,
        baseHash,
        content,
        diff,
        warnings,
        findings,
        created,
        expires,
        McpProposeTools.TYPE_METADATA.equals(type)
            ? McpMetadataTools.PROPOSE_METADATA_OBJECT
            : null,
        null);
  }

  /** A change to a pipeline or workflow, or a new one. */
  public McpProposal(
      String id,
      String type,
      String path,
      boolean create,
      String baseHash,
      String content,
      String diff,
      List<String> warnings,
      List<Finding> findings,
      Instant created,
      Instant expires) {
    this(
        id, type, null, path, create, baseHash, content, diff, warnings, findings, created,
        expires);
  }

  /**
   * A problem a static check finds.
   *
   * @param severity {@code error} or {@code warning}
   * @param code the code of the check, or null
   * @param source the transform or action it is about, or null
   * @param message what is wrong
   * @param isNew true when the file as it is now does not have it
   */
  public record Finding(
      String severity, String code, String source, String message, boolean isNew) {}
}
