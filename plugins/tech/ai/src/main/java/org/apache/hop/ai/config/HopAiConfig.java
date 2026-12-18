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

package org.apache.hop.ai.config;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;

/** Global AI advisory options stored in hop-config.json. Credentials live on {@code AiProvider}. */
@Getter
@Setter
public class HopAiConfig {

  public static final String HOP_CONFIG_KEY = "hopAiConfig";

  /**
   * Default context-file list: none. A project's AGENTS.md is usually written for coding agents,
   * and whatever a listed file says goes into the system prompt as instructions, so adding one is
   * the user's choice.
   */
  public static final String DEFAULT_EXTRA_CONTEXT_FILES = "";

  /**
   * Default extra notes: none. The facts models otherwise get wrong (case-sensitive metadata names,
   * run-configuration types, terminology) come with the plugin in {@code ai-context.md}.
   */
  public static final String DEFAULT_EXTRA_CONTEXT = "";

  /** Default number of MCP tool calls the model may make for one question. */
  public static final int DEFAULT_MAX_TOOL_CALLS = 10;

  /** Default number of characters of one MCP tool result that are sent to the model. */
  public static final int DEFAULT_MAX_TOOL_RESULT_CHARS = 20_000;

  /**
   * The extra notes earlier versions set by default. They repeat {@code ai-context.md}, so a
   * configuration that still holds them unchanged is read as having none; see {@link
   * #normalizeExtraContext(String)}.
   */
  static final String LEGACY_DEFAULT_EXTRA_CONTEXT =
      """
      Hop metadata names are case-sensitive.
      Pipeline run configurations and workflow run configurations are different metadata types.
      Do not guess names of existing metadata, transforms, or actions that are not in the prompt context. New objects the user asked to create should use the names they gave.
      Variables use ${NAME}. Prefer variables or a resolver for secrets.
      Hop uses pipelines (.hpl) and workflows (.hwf) with transforms and actions, not Kettle transformations, jobs, steps, or job entries.
      """;

  /** Master switch. Default false so privacy-sensitive installs stay dark. */
  private boolean aiEnabled;

  /** Name of the default {@code AiProvider} metadata object for GUI advisors. */
  private String defaultProviderName = "";

  /** When true, advisors may send full pipeline/workflow XML when the session asks for it. */
  private boolean allowSendFullXml;

  /**
   * Keep the conversations of each project when Hop GUI closes, in the audit folder ({@code
   * HOP_AUDIT_FOLDER}), next to the other things Hop GUI remembers per project.
   */
  private boolean keepConversations = true;

  /** What happens to a running question when its window closes. */
  private AiRequestOnClose requestOnClose = AiRequestOnClose.FINISH_IN_BACKGROUND;

  /**
   * Standing notes appended to every advisor system prompt (conventions, case-sensitivity, naming).
   */
  private String extraContext = DEFAULT_EXTRA_CONTEXT;

  /**
   * One VFS path per line. Existing files are appended to the system prompt; missing files are
   * skipped. Empty by default.
   */
  private String extraContextFiles = DEFAULT_EXTRA_CONTEXT_FILES;

  /** How many MCP tool calls the model may make for one question. */
  private int maxToolCalls = DEFAULT_MAX_TOOL_CALLS;

  /** How many characters of one MCP tool result are sent to the model; the rest is cut. */
  private int maxToolResultChars = DEFAULT_MAX_TOOL_RESULT_CHARS;

  /**
   * The MCP servers this user allowed the AI Assistant to start or connect to: a fingerprint of
   * what each one runs or calls. A project's connection that runs or calls something else asks
   * first.
   */
  private List<String> approvedMcpServers = new ArrayList<>();

  public HopAiConfig() {}

  /** Never null, also for a configuration saved before the option existed. */
  public List<String> getApprovedMcpServers() {
    if (approvedMcpServers == null) {
      approvedMcpServers = new ArrayList<>();
    }
    return approvedMcpServers;
  }

  /**
   * The notes as they are kept: blank is none, and the unchanged notes of earlier versions are none
   * as well, since the plugin's own notes now say the same.
   */
  public static String normalizeExtraContext(String notes) {
    if (notes == null || notes.isBlank()) {
      return "";
    }
    if (collapse(notes).equals(collapse(LEGACY_DEFAULT_EXTRA_CONTEXT))) {
      return "";
    }
    return notes;
  }

  private static String collapse(String text) {
    return text.strip().replaceAll("\\s+", " ");
  }

  public void setExtraContext(String extraContext) {
    this.extraContext = normalizeExtraContext(extraContext);
  }

  /** At least one; the default for a configuration saved without the option. */
  public int getMaxToolCalls() {
    return maxToolCalls > 0 ? maxToolCalls : DEFAULT_MAX_TOOL_CALLS;
  }

  /** At least one; the default for a configuration saved without the option. */
  public int getMaxToolResultChars() {
    return maxToolResultChars > 0 ? maxToolResultChars : DEFAULT_MAX_TOOL_RESULT_CHARS;
  }

  /** Never null, also for a configuration saved before the option existed. */
  public AiRequestOnClose getRequestOnClose() {
    return requestOnClose == null ? AiRequestOnClose.FINISH_IN_BACKGROUND : requestOnClose;
  }

  public HopAiConfig(HopAiConfig other) {
    if (other == null) {
      return;
    }
    this.aiEnabled = other.aiEnabled;
    this.defaultProviderName = other.defaultProviderName;
    this.allowSendFullXml = other.allowSendFullXml;
    this.keepConversations = other.keepConversations;
    this.requestOnClose = other.requestOnClose;
    this.extraContext = other.extraContext;
    this.extraContextFiles = other.extraContextFiles;
    this.maxToolCalls = other.maxToolCalls;
    this.maxToolResultChars = other.maxToolResultChars;
    this.approvedMcpServers = new ArrayList<>(other.getApprovedMcpServers());
  }
}
