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

package org.apache.hop.ai.engine;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.exception.InvalidRequestException;
import dev.langchain4j.exception.JsonException;
import dev.langchain4j.exception.UnsupportedFeatureException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ResponseFormat;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.apache.hop.ai.advisor.AiAdvisorPrompt;
import org.apache.hop.ai.advisor.AiAdvisorRequest;
import org.apache.hop.ai.advisor.AiAdvisorResponse;
import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.ai.advisor.AiProposalValidation;
import org.apache.hop.ai.advisor.IAiAdvisor;
import org.apache.hop.ai.advisors.pipeline.PipelineAiAdvisor;
import org.apache.hop.ai.advisors.workflow.WorkflowAiAdvisor;
import org.apache.hop.ai.config.HopAiConfig;
import org.apache.hop.ai.config.HopAiConfigSingleton;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.metadata.McpServerConnection;
import org.apache.hop.ai.provider.IAiChatProvider;
import org.apache.hop.ai.session.AiAdvisorSession;
import org.apache.hop.ai.session.AiAdvisorTurn;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEditor;

/** Runs one advisory turn: advisor prompt → {@link AiChatFactory} → parsed response. */
public final class AiAdvisorEngine {

  private static final Class<?> PKG = AiAdvisorEngine.class;

  private AiAdvisorEngine() {}

  public static AiAdvisorResponse advise(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    return advise(session, advisor, variables, metadataProvider, null);
  }

  /**
   * Prepare and send in one go, for callers without a UI thread (tests, the evaluation).
   *
   * @param logExcerpt execution log captured on the UI thread, or null to read it from the
   *     session's log supplier
   */
  public static AiAdvisorResponse advise(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String logExcerpt)
      throws HopException {
    Prepared prepared = prepare(session, advisor, variables, metadataProvider, logExcerpt);
    AiAdvisorResponse response = execute(session, advisor, variables, prepared);
    session.removePendingAppliedSummaries(prepared.request().getAppliedChangeSummaries());
    return response;
  }

  /**
   * What {@link #prepare} built: everything the model call needs, taken from the open file.
   *
   * @param toolConnections the MCP server connections whose tools the model may call; empty for a
   *     question without tools
   */
  public record Prepared(
      AiProvider provider,
      AiAdvisorPrompt prompt,
      List<ChatMessage> history,
      AiAdvisorRequest request,
      List<McpServerConnection> toolConnections) {

    public Prepared {
      toolConnections = toolConnections == null ? List.of() : List.copyOf(toolConnections);
    }

    /** Rough size of what is sent: instructions, history and the question with its context. */
    public int estimatedTokens() {
      int tokens =
          estimateTokens(prompt.getSystemPrompt()) + estimateTokens(prompt.getUserPrompt());
      for (ChatMessage message : history) {
        tokens += estimateTokens(messageText(message));
      }
      return tokens;
    }
  }

  /**
   * Build the question on the UI thread. It reads the open pipeline or workflow (XML, check
   * results, settings), which the user may be editing; doing that from a background thread can fail
   * half way or send a mix of old and new.
   *
   * @param logExcerpt execution log captured on the UI thread. When non-null it is used as-is so
   *     SWT log widgets are not touched here.
   */
  public static Prepared prepare(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String logExcerpt)
      throws HopException {
    HopAiConfig config = HopAiConfigSingleton.getConfig();
    if (!config.isAiEnabled()) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiAdvisorEngine.Disabled"));
    }
    if (advisor == null) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiAdvisorEngine.NoAdvisor"));
    }
    AiProvider provider = loadProvider(session, metadataProvider);
    AiAdvisorRequest request = toRequest(session, variables, metadataProvider, logExcerpt);
    AiAdvisorPrompt prompt = advisor.buildPrompt(request);
    AiAdvisorExtraContext.apply(prompt, advisor, variables);
    // The answer is checked in the background against a copy, not the file the user may edit.
    request.setArtifact(snapshot(request.getArtifact(), metadataProvider, variables));
    List<ChatMessage> history = historyFrom(session);
    int contextSize = AiProviderSettings.contextBudget(provider, variables);
    Integer maxOutputTokens = AiProviderSettings.maxOutputTokens(provider, variables);
    try {
      checkPromptFits(
          provider.getName(),
          contextSize,
          maxOutputTokens,
          prompt.getSystemPrompt(),
          prompt.getUserPrompt(),
          history);
    } catch (AiUserException tooLarge) {
      // Unchecking items under Sharing only helps when the question fits without them.
      int minimum = minimumTokens(session, advisor, variables, metadataProvider);
      int reserve = answerReserve(contextSize, maxOutputTokens);
      if (minimum + reserve > contextSize) {
        throw new AiUserException(
            BaseMessages.getString(
                PKG,
                "AiAdvisorEngine.PromptTooLarge.Minimum",
                Integer.toString(minimum),
                provider.getName(),
                Integer.toString(contextSize),
                Integer.toString(reserve)));
      }
      throw tooLarge;
    }
    return new Prepared(
        provider, prompt, history, request, AiMcpTools.assistantConnections(metadataProvider));
  }

  /**
   * The size of the question with nothing optional: every Sharing option off, no selected metadata,
   * no focus, no log and no conversation history. What always goes along, the instructions and the
   * basics, is left.
   */
  static int minimumTokens(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    try {
      AiAdvisorRequest request = toRequest(session, variables, metadataProvider, "");
      request.setInclusions(new LinkedHashMap<>());
      request.setMetadataSelections(new ArrayList<>());
      request.setInclusionSelections(new LinkedHashMap<>());
      request.setFocusNodeName("");
      request.setAppliedChangeSummaries(new ArrayList<>());
      request.setFollowUp(false);
      AiAdvisorPrompt minimal = advisor.buildPrompt(request);
      AiAdvisorExtraContext.apply(minimal, advisor, variables);
      return estimateTokens(minimal.getSystemPrompt()) + estimateTokens(minimal.getUserPrompt());
    } catch (HopException | RuntimeException e) {
      return 0;
    }
  }

  /**
   * Send a prepared question and read the answer. Runs in the background. MCP tools that may change
   * things are not called: no one is asked.
   */
  public static AiAdvisorResponse execute(
      AiAdvisorSession session, IAiAdvisor advisor, IVariables variables, Prepared prepared)
      throws HopException {
    return execute(session, advisor, variables, prepared, IAiToolCallHandler.NONE);
  }

  /**
   * Send a prepared question and read the answer. Runs in the background.
   *
   * @param toolCalls asks the user before an MCP tool that may change things, and shows the calls
   */
  public static AiAdvisorResponse execute(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      Prepared prepared,
      IAiToolCallHandler toolCalls)
      throws HopException {
    if (session.isCancelled()) {
      throw new HopException(BaseMessages.getString(PKG, "AiAdvisorEngine.Cancelled"));
    }
    AiAdvisorPrompt prompt = prepared.prompt();
    AiChatResult chat = ask(session, advisor, prepared, variables, toolCalls);
    if (session.isCancelled() || Thread.currentThread().isInterrupted()) {
      throw new HopException(BaseMessages.getString(PKG, "AiAdvisorEngine.Cancelled"));
    }
    AiAdvisorResponse parsed = advisor.parseResponse(chat.getText());
    if (parsed == null) {
      parsed = new AiAdvisorResponse();
      parsed.setMarkdownAdvice("");
    }
    parsed.setInputTokenCount(chat.getInputTokenCount());
    parsed.setOutputTokenCount(chat.getOutputTokenCount());
    parsed.setDurationMs(chat.getDurationMs());
    // Parameters written as "key: value" text instead of in the block.
    AiProposalTextRecovery.fill(parsed, chat.getText());
    if (!AiProposalIntent.wasOffered(prepared.request())) {
      // Asked for an explanation, without the proposal format: no proposals to check or repair.
      return parsed;
    }
    if (parsed.getProposalParseError() == null
        && (parsed.getProposals() == null || parsed.getProposals().isEmpty())
        && mentionsProposals(chat.getText())) {
      // The answer talks about proposals or names proposal types, but holds none: small models
      // sometimes describe the change and leave the block out or empty.
      parsed.setProposalParseError(BaseMessages.getString(PKG, "AiAdvisorEngine.ProposalsMissing"));
    }
    if (parsed.getProposalParseError() == null && usesHopProposalSchema(advisor)) {
      // Proposals outside the schema (an unknown type, a made-up risk level, no parameters).
      parsed.setProposalParseError(AiProposalSchema.check(parsed.getProposals()));
    }
    if (parsed.getProposalParseError() == null) {
      // Proposals that would be blocked in the review: tell the model why, once.
      String blocked = blockedReasons(advisor, prepared.request(), parsed.getProposals());
      if (blocked != null) {
        parsed.setProposalParseError(blocked);
      }
    }
    if (parsed.getProposalParseError() != null && !session.isCancelled()) {
      List<AiProposal> before =
          parsed.getProposals() == null ? List.of() : new ArrayList<>(parsed.getProposals());
      repairProposals(
          prepared.provider(), variables, advisor, prompt, prepared.history(), chat, parsed);
      if (!withdrawn(parsed)
          && !before.isEmpty()
          && blockedCount(advisor, prepared.request(), before)
              < blockedCount(advisor, prepared.request(), parsed.getProposals())) {
        // Keep whichever set the review can apply more of.
        parsed.setProposals(new ArrayList<>(before));
        parsed.setProposalBlockPresent(true);
      }
      if (parsed.getProposalParseError() != null
          && parsed.getProposals() != null
          && !parsed.getProposals().isEmpty()) {
        // The review shows what is still wrong per proposal; no need to repeat it in the turn.
        parsed.setProposalParseError(null);
      }
    }
    return parsed;
  }

  /**
   * Put the data catalog's answers in the question. Read here, in the background: the UI thread
   * built the prompt and must not wait for a catalog. Only as much as still fits the context the
   * question was checked against. Does nothing when the answers are already in the question.
   *
   * @param systemPrompt the instructions as they are sent, with those of the MCP servers
   * @param toolChars the characters of JSON the tool definitions take
   */
  private static void fillCatalog(
      Prepared prepared, IVariables variables, String systemPrompt, int toolChars) {
    AiAdvisorPrompt prompt = prepared.prompt();
    int room =
        roomLeft(
            AiProviderSettings.contextBudget(prepared.provider(), variables),
            AiProviderSettings.maxOutputTokens(prepared.provider(), variables),
            systemPrompt,
            prompt.getUserPrompt(),
            prepared.history());
    AiAdvisorCatalogContext.fill(prepared.request(), prompt, room - toolChars);
  }

  /**
   * Send the question. With Structured answers on the provider, the answer is held to {@link
   * AiProposalSchema} where the provider type allows it, and turned back into the usual text. When
   * the provider refuses the schema, the question is asked again without it.
   */
  static AiChatResult ask(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      Prepared prepared,
      IVariables variables,
      IAiToolCallHandler toolCalls)
      throws HopException {
    AiProvider provider = prepared.provider();
    AiAdvisorPrompt prompt = prepared.prompt();
    boolean structuredAnswers =
        provider.isStructuredAnswers()
            && usesHopProposalSchema(advisor)
            && AiProposalIntent.wasOffered(prepared.request());
    AiChatResult withTools =
        askWithTools(session, prepared, variables, structuredAnswers, toolCalls);
    if (withTools != null) {
      return withTools;
    }
    fillCatalog(prepared, variables, prompt.getSystemPrompt(), 0);
    if (structuredAnswers) {
      try {
        AiChatResult structured =
            AiChatFactory.generateStructured(
                provider,
                variables,
                structuredSystemPrompt(prompt.getSystemPrompt()),
                prompt.getUserPrompt(),
                prepared.history(),
                AiProposalSchema.schema());
        if (structured != null) {
          return new AiChatResult(
              AiProposalSchema.toAnswerText(structured.getText()),
              structured.getInputTokenCount(),
              structured.getOutputTokenCount(),
              structured.getDurationMs());
        }
      } catch (HopException e) {
        // Only when the provider refused the schema is asking without it any use. A timeout, a
        // rejected key or a rate limit would fail again, after the same wait and cost.
        if (session.isCancelled() || Thread.currentThread().isInterrupted() || !schemaRefused(e)) {
          throw e;
        }
        LogChannel.GENERAL.logBasic(
            BaseMessages.getString(
                PKG, "AiAdvisorEngine.StructuredFailed", provider.getName(), e.getMessage()));
      }
    }
    return AiChatFactory.generateResult(
        provider, variables, prompt.getSystemPrompt(), prompt.getUserPrompt(), prepared.history());
  }

  /** Provider and model pairs that refused a request with tools, in this Hop run. */
  private static final Set<String> TOOLS_REFUSED = ConcurrentHashMap.newKeySet();

  /**
   * Ask with the tools of the MCP server connections on offer.
   *
   * @return the answer, or null to ask as without tools: there are no connections or none can be
   *     reached, the provider type can't take tools, or the model refused them before any ran
   */
  static AiChatResult askWithTools(
      AiAdvisorSession session,
      Prepared prepared,
      IVariables variables,
      boolean structured,
      IAiToolCallHandler toolCalls)
      throws HopException {
    AiProvider provider = prepared.provider();
    if (prepared.toolConnections().isEmpty() || !canTakeTools(provider)) {
      return null;
    }
    ChatModel model;
    try {
      model = AiChatModelFactory.createChatModel(provider, "", variables);
    } catch (HopException e) {
      // A provider type the factory cannot drive, such as Hugging Face.
      return null;
    }
    return askWithTools(model, session, prepared, variables, structured, toolCalls);
  }

  /** Whether questions to this provider can go with MCP tools; the model may still refuse them. */
  private static boolean canTakeTools(AiProvider provider) {
    return !(provider.getProvider() instanceof IAiChatProvider);
  }

  static AiChatResult askWithTools(
      ChatModel model,
      AiAdvisorSession session,
      Prepared prepared,
      IVariables variables,
      boolean structured,
      IAiToolCallHandler toolCalls)
      throws HopException {
    AiProvider provider = prepared.provider();
    AiAdvisorPrompt prompt = prepared.prompt();
    String modelName = modelName(model);
    String refusalKey = provider.getName() + "|" + modelName;
    if (TOOLS_REFUSED.contains(refusalKey)) {
      return null;
    }
    String sessionId = session != null ? session.getId() : null;
    AiMcpTools tools =
        AiMcpSessionTools.acquire(
            sessionId, prepared.toolConnections(), variables, LogChannel.GENERAL, toolCalls);
    try {
      if (tools.isEmpty()) {
        return null;
      }
      ResponseFormat format =
          structured
              ? AiChatModelFactory.responseFormatFor(model, AiProposalSchema.schema())
              : null;
      String systemPrompt = tools.withServerInstructions(prompt.getSystemPrompt());
      // Only now is it known what the servers add, which leaves less room for the catalog.
      fillCatalog(prepared, variables, systemPrompt, tools.definitionChars());
      SystemMessage plain = new SystemMessage(systemPrompt);
      List<ChatMessage> messages = new ArrayList<>();
      messages.add(
          format != null ? new SystemMessage(structuredSystemPrompt(systemPrompt)) : plain);
      messages.addAll(prepared.history());
      messages.add(new UserMessage(prompt.getUserPrompt()));
      HopAiConfig config = HopAiConfigSingleton.getConfig();
      AiToolLoop loop =
          new AiToolLoop(
              model,
              modelName,
              provider.getName(),
              tools,
              config.getMaxToolCalls(),
              config.getMaxToolResultChars(),
              toolCalls,
              session::isCancelled);
      AiToolLoop.Answer answer = loop.run(messages, format, plain);
      AiChatResult result = answer.result();
      if (!answer.formatted()) {
        return result;
      }
      return new AiChatResult(
          AiProposalSchema.toAnswerText(result.getText()),
          result.getInputTokenCount(),
          result.getOutputTokenCount(),
          result.getDurationMs());
    } catch (AiToolLoop.ToolsRefusedException e) {
      if (e.noTools()) {
        // Asked as without tools from now on: a second refusal would cost the same wait again.
        TOOLS_REFUSED.add(refusalKey);
        LogChannel.GENERAL.logBasic(
            BaseMessages.getString(
                PKG,
                "AiAdvisorEngine.ToolsRefused",
                provider.getName(),
                modelName,
                e.getMessage()));
      } else {
        LogChannel.GENERAL.logBasic(
            BaseMessages.getString(
                PKG,
                "AiAdvisorEngine.ToolsRefusedOnce",
                provider.getName(),
                modelName,
                e.getMessage()));
      }
      return null;
    } finally {
      AiMcpSessionTools.release(sessionId, tools);
    }
  }

  private static String modelName(ChatModel model) {
    try {
      return Const.NVL(model.defaultRequestParameters().modelName(), "");
    } catch (RuntimeException e) {
      return "";
    }
  }

  /** Forget which models refused tools; for tests. */
  static void clearToolRefusals() {
    TOOLS_REFUSED.clear();
  }

  /**
   * Whether a failed structured request failed on the request itself: the provider or model does
   * not take the schema (HTTP 400, an unsupported feature), or the answer was not the JSON asked
   * for.
   */
  static boolean schemaRefused(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof InvalidRequestException
          || cause instanceof UnsupportedFeatureException
          || cause instanceof JsonException) {
        return true;
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  /**
   * Whether the advisor's proposals are the Hop pipeline and workflow types of {@link
   * AiProposalSchema}. Advisors of other plugins have types of their own (CREATE_HUB, …), which the
   * schema would reject.
   */
  static boolean usesHopProposalSchema(IAiAdvisor advisor) {
    return advisor instanceof PipelineAiAdvisor || advisor instanceof WorkflowAiAdvisor;
  }

  /** The instructions with the answer format of {@link AiProposalSchema} added. */
  static String structuredSystemPrompt(String systemPrompt) throws HopException {
    return systemPrompt
        + "\n\n"
        + AiPromptLoader.load(AiM2PromptSupport.PROMPT_ROOT, "structured-answer.txt");
  }

  /**
   * A copy of the open pipeline or workflow for the background checks. When it cannot be copied (a
   * plugin is missing) the checks read the original: they only read, and a failure there only skips
   * the repair. Artifacts of other advisors are passed on as they are.
   */
  static Object snapshot(Object artifact, IHopMetadataProvider provider, IVariables variables) {
    Object copy = null;
    if (artifact instanceof PipelineMeta pipelineMeta) {
      copy = PipelineEditor.copy(pipelineMeta, provider);
    } else if (artifact instanceof WorkflowMeta workflowMeta) {
      copy =
          WorkflowEditor.copy(
              workflowMeta,
              provider,
              variables != null ? variables : Variables.getADefaultVariableSpace());
    }
    return copy != null ? copy : artifact;
  }

  static int blockedCount(
      IAiAdvisor advisor, AiAdvisorRequest request, List<AiProposal> proposals) {
    if (request == null
        || request.getArtifact() == null
        || proposals == null
        || proposals.isEmpty()) {
      return Integer.MAX_VALUE;
    }
    try {
      int blocked = 0;
      for (AiProposalValidation validation : advisor.validateProposals(request, proposals)) {
        if (validation != null && validation.isBlocked()) {
          blocked++;
        }
      }
      // Nothing to apply is worse than anything to apply.
      return blocked == proposals.size() ? Integer.MAX_VALUE - 1 : blocked;
    } catch (RuntimeException e) {
      return Integer.MAX_VALUE;
    }
  }

  /**
   * Why proposals would be blocked in the review, one line each, or null when none would be. Only
   * reads the open file; a failure to check is not a reason to bother the model.
   */
  static String blockedReasons(
      IAiAdvisor advisor, AiAdvisorRequest request, List<AiProposal> proposals) {
    if (request == null
        || request.getArtifact() == null
        || proposals == null
        || proposals.isEmpty()) {
      return null;
    }
    try {
      List<AiProposalValidation> validations = advisor.validateProposals(request, proposals);
      StringBuilder reasons = new StringBuilder();
      for (int i = 0; i < validations.size() && i < proposals.size(); i++) {
        AiProposalValidation validation = validations.get(i);
        if (validation != null && validation.isBlocked()) {
          reasons
              .append("\n- proposal ")
              .append(i + 1)
              .append(" (")
              .append(proposals.get(i).getType())
              .append("): ")
              .append(validation.getReason());
        }
      }
      return reasons.isEmpty()
          ? null
          : BaseMessages.getString(PKG, "AiAdvisorEngine.ProposalsBlocked") + reasons;
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * Ask once for a corrected {@code hop_proposals} block when the first one could not be read.
   * Small models get the JSON wrong more often than the advice. The advice text of the first answer
   * is kept; only the proposals come from the repair. When the repair fails as well, the first
   * error stays on the response so the user sees why there is nothing to review.
   */
  static void repairProposals(
      AiProvider provider,
      IVariables variables,
      IAiAdvisor advisor,
      AiAdvisorPrompt prompt,
      List<ChatMessage> history,
      AiChatResult first,
      AiAdvisorResponse parsed) {
    List<ChatMessage> conversation = new ArrayList<>(history);
    conversation.add(new UserMessage(prompt.getUserPrompt()));
    conversation.add(new AiMessage(first.getText()));
    String instruction =
        parsed.getProposalParseError()
            + " Reply with only the corrected ```hop_proposals block: a JSON object with a"
            + " \"proposals\" array, as described in the proposal schema. Every proposal needs"
            + " its \"parameters\" object, and names must be the exact names of existing"
            + " transforms or actions, or of ones added in the same block. No other text. If you"
            + " did not mean to propose a change, reply with {\"proposals\": []} in that block.";
    try {
      AiChatResult repair =
          AiChatFactory.generateResult(
              provider, variables, prompt.getSystemPrompt(), instruction, conversation, true);
      AiAdvisorResponse repaired = advisor.parseResponse(fenced(repair.getText()));
      if (repaired != null
          && repaired.isProposalBlockPresent()
          && repaired.getProposalParseError() == null) {
        // Either the proposals, or an empty list: the model confirms there is no change.
        AiProposalTextRecovery.fill(repaired, repair.getText());
        parsed.setProposals(
            repaired.getProposals() != null ? repaired.getProposals() : new ArrayList<>());
        parsed.setProposalParseError(null);
        parsed.setProposalBlockPresent(!parsed.getProposals().isEmpty());
      }
      parsed.setInputTokenCount(sum(parsed.getInputTokenCount(), repair.getInputTokenCount()));
      parsed.setOutputTokenCount(sum(parsed.getOutputTokenCount(), repair.getOutputTokenCount()));
      parsed.setDurationMs(sum(parsed.getDurationMs(), repair.getDurationMs()));
    } catch (HopException e) {
      // Keep the first answer and its parse error.
    }
  }

  /**
   * Whether the repair answered with an empty list: the model confirms it meant no change, so the
   * proposals of the first answer are withdrawn, not kept as the better set.
   */
  static boolean withdrawn(AiAdvisorResponse repaired) {
    return repaired.getProposalParseError() == null
        && (repaired.getProposals() == null || repaired.getProposals().isEmpty());
  }

  /** In JSON-only mode the reply is the bare object; give it the fence the parser looks for. */
  static String fenced(String text) {
    if (text == null) {
      return "";
    }
    String trimmed = text.trim();
    if (trimmed.startsWith("{") && !trimmed.contains("```")) {
      return "```hop_proposals\n" + trimmed + "\n```";
    }
    return text;
  }

  private static Integer sum(Integer a, Integer b) {
    return a == null ? b : b == null ? a : Integer.valueOf(a + b);
  }

  private static Long sum(Long a, Long b) {
    return a == null ? b : b == null ? a : Long.valueOf(a + b);
  }

  /**
   * The applied-change summaries are copied, not taken: they stay on the session until the answer
   * to this question is recorded, so a question that fails or is cancelled sends them again.
   */
  static AiAdvisorRequest toRequest(
      AiAdvisorSession session,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String logExcerpt) {
    AiAdvisorRequest request = new AiAdvisorRequest();
    if (session == null) {
      return request;
    }
    request.setLocation(session.getLocation());
    request.setScenarioId(session.getScenarioId());
    request.setUserPrompt(
        session.isEmpty()
            ? ""
            : session.getTurns().get(session.getTurns().size() - 1).getUserPrompt());
    request.setFocusNodeName(session.getFocusNodeName());
    request.setAiProviderName(session.getProviderName());
    request.setVariables(variables);
    request.setMetadataProvider(metadataProvider);
    request.setArtifact(session.getArtifact());
    request.setInclusions(
        session.getInclusions() == null
            ? new LinkedHashMap<>()
            : new LinkedHashMap<>(session.getInclusions()));
    request.setMetadataSelections(
        session.getMetadataSelections() == null
            ? new ArrayList<>()
            : new ArrayList<>(session.getMetadataSelections()));
    request.setAttributes(copyAttributes(session.getAttributes()));
    request.setInclusionSelections(copyInclusionSelections(session.getInclusionSelections()));
    request.setFollowUp(hasSuccessfulPriorTurn(session));
    request.setAppliedChangeSummaries(List.copyOf(session.getPendingAppliedSummaries()));
    if (logExcerpt != null) {
      request.setLogExcerpt(logExcerpt);
    } else if (session.getLogSupplier() != null) {
      request.setLogExcerpt(session.getLogSupplier().get());
    }
    return request;
  }

  static Map<String, Object> copyAttributes(Map<String, Object> source) {
    return source == null ? new LinkedHashMap<>() : new LinkedHashMap<>(source);
  }

  static Map<String, List<String>> copyInclusionSelections(Map<String, List<String>> source) {
    Map<String, List<String>> copy = new LinkedHashMap<>();
    if (source == null) {
      return copy;
    }
    for (Map.Entry<String, List<String>> entry : source.entrySet()) {
      copy.put(
          entry.getKey(),
          entry.getValue() == null ? new ArrayList<>() : new ArrayList<>(entry.getValue()));
    }
    return copy;
  }

  public static AiProvider loadProvider(
      AiAdvisorSession session, IHopMetadataProvider metadataProvider) throws HopException {
    String name = session.getProviderName();
    if (Utils.isEmpty(name)) {
      name = HopAiConfigSingleton.getConfig().getDefaultProviderName();
    }
    if (Utils.isEmpty(name)) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiAdvisorEngine.NoProvider"));
    }
    AiProvider provider;
    try {
      provider = metadataProvider.getSerializer(AiProvider.class).load(name);
    } catch (HopException e) {
      throw new AiUserException(
          BaseMessages.getString(PKG, "AiAdvisorEngine.ProviderNotLoaded", name), e);
    }
    if (provider == null) {
      throw new AiUserException(
          BaseMessages.getString(PKG, "AiAdvisorEngine.ProviderNotFound", name));
    }
    if (!Utils.isEmpty(session.getModelName())) {
      provider = provider.withChatModel(session.getModelName());
    }
    return provider;
  }

  private static final java.util.regex.Pattern PROPOSAL_MENTION =
      java.util.regex.Pattern.compile(
          "\\b(ADD_TRANSFORM|ADD_ACTION|ADD_PIPELINE_HOP|ADD_WORKFLOW_HOP|CONFIGURE_TRANSFORM"
              + "|CONFIGURE_ACTION|SAVE_METADATA|DELETE_TRANSFORM|DELETE_ACTION|RENAME_TRANSFORM"
              + "|RENAME_ACTION|REPLACE_TRANSFORM|REPLACE_ACTION|hop_proposals"
              // Parameters written out as a list instead of a block.
              + "|transformPluginId|actionPluginId|fromTransform|toTransform|fromAction|toAction)\\b");

  static boolean mentionsProposals(String text) {
    return text != null && PROPOSAL_MENTION.matcher(text).find();
  }

  /**
   * An earlier answer as the model should remember it: its prose and a clean, valid block of the
   * proposals as they were read. Not the original text: a small model copies its own earlier
   * answers, so a broken block there gets repeated in every follow-up.
   */
  static String answerForHistory(AiAdvisorTurn turn) {
    String advice = Const.NVL(turn.getAssistantAdvice(), "");
    if (turn.getProposals() == null || turn.getProposals().isEmpty()) {
      return advice;
    }
    List<Map<String, Object>> proposals = new ArrayList<>();
    for (AiProposal proposal : turn.getProposals()) {
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("id", Const.NVL(proposal.getId(), Integer.toString(proposals.size() + 1)));
      entry.put("description", Const.NVL(proposal.getDescription(), ""));
      entry.put("riskLevel", Const.NVL(proposal.getRiskLevel(), "LOW"));
      entry.put("type", proposal.getType());
      entry.put("parameters", proposal.getParameters());
      proposals.add(entry);
    }
    try {
      return advice
          + "\n\n```hop_proposals\n"
          + HopJson.newMapper().writeValueAsString(Map.of("proposals", proposals))
          + "\n```";
    } catch (Exception e) {
      return advice;
    }
  }

  /** Roughly four characters per token for English text and code; JSON packs a little tighter. */
  static final int CHARS_PER_TOKEN = 4;

  /** Characters per token of JSON such as a data catalog's answers. */
  static final int JSON_CHARS_PER_TOKEN = 3;

  /** Kept free for the answer when the provider sets no output limit. */
  static final int DEFAULT_ANSWER_RESERVE = 2_048;

  static int estimateTokens(String text) {
    return text == null ? 0 : (text.length() + CHARS_PER_TOKEN - 1) / CHARS_PER_TOKEN;
  }

  /**
   * Stop before sending a prompt that clearly does not fit the provider's context window. Ollama
   * would drop the start of it without a word, which loses the instructions and the context, and
   * hosted providers reject it. Only clear overflows are stopped: the estimate is rough.
   *
   * @param contextSize the window in tokens; see {@link AiProviderSettings#contextBudget}
   */
  static void checkPromptFits(
      String providerName,
      int contextSize,
      Integer maxOutputTokens,
      String systemPrompt,
      String userPrompt,
      List<ChatMessage> history)
      throws HopException {
    int tokens = promptTokens(systemPrompt, userPrompt, history);
    int reserve = answerReserve(contextSize, maxOutputTokens);
    if (tokens + reserve > contextSize) {
      throw new AiUserException(
          BaseMessages.getString(
              PKG,
              "AiAdvisorEngine.PromptTooLarge",
              Integer.toString(tokens),
              providerName,
              Integer.toString(contextSize),
              Integer.toString(reserve)));
    }
  }

  /** The estimated tokens of a question: its instructions, its text, and the history with it. */
  static int promptTokens(String systemPrompt, String userPrompt, List<ChatMessage> history) {
    int tokens = estimateTokens(systemPrompt) + estimateTokens(userPrompt);
    for (ChatMessage message : history) {
      if (message instanceof UserMessage user && user.hasSingleText()) {
        tokens += estimateTokens(user.singleText());
      } else if (message instanceof AiMessage ai) {
        tokens += estimateTokens(ai.text());
      }
    }
    return tokens;
  }

  /**
   * How many characters of JSON can still be added to a question that {@link #checkPromptFits} let
   * through, so it still fits. The estimate is rough, so a tenth of the window stays free, and JSON
   * full of names and URNs is counted at {@link #JSON_CHARS_PER_TOKEN}: it takes more tokens than
   * prose.
   */
  static int roomLeft(
      int contextSize,
      Integer maxOutputTokens,
      String systemPrompt,
      String userPrompt,
      List<ChatMessage> history) {
    int tokens =
        contextSize
            - answerReserve(contextSize, maxOutputTokens)
            - promptTokens(systemPrompt, userPrompt, history)
            - contextSize / 10;
    return Math.max(0, tokens) * JSON_CHARS_PER_TOKEN;
  }

  /** The tokens kept free for the answer: the provider's output limit, or a share of the window. */
  static int answerReserve(int contextSize, Integer maxOutputTokens) {
    return maxOutputTokens != null
        ? maxOutputTokens
        : Math.min(DEFAULT_ANSWER_RESERVE, contextSize / 4);
  }

  /**
   * What the next question would send, for the user to read before sending it: the instructions,
   * how much conversation history goes along, and the question with its context. Nothing is
   * connected to or looked up for it, so the MCP servers that add their instructions and tools are
   * only named.
   *
   * @param question the text in the question field; a placeholder is used when it is empty
   */
  public static String preview(
      AiAdvisorSession session,
      IAiAdvisor advisor,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String logExcerpt,
      String question)
      throws HopException {
    if (advisor == null) {
      throw new HopException(BaseMessages.getString(PKG, "AiAdvisorEngine.NoAdvisor"));
    }
    AiAdvisorRequest request = toRequest(session, variables, metadataProvider, logExcerpt);
    request.setUserPrompt(Utils.isEmpty(question) ? "(your question)" : question.trim());
    request.setFollowUp(hasAnswer(session.getTurns(), session.getTurns().size()));
    AiAdvisorPrompt prompt = advisor.buildPrompt(request);
    AiAdvisorExtraContext.apply(prompt, advisor, variables);
    if (usesHopProposalSchema(advisor)
        && AiProposalIntent.wasOffered(request)
        && usesStructuredAnswers(session, metadataProvider)) {
      prompt.setSystemPrompt(structuredSystemPrompt(prompt.getSystemPrompt()));
    }
    List<ChatMessage> history = historyFrom(session.getTurns(), session.getTurns().size());
    int historyTokens = 0;
    for (ChatMessage message : history) {
      historyTokens += estimateTokens(messageText(message));
    }
    int total =
        estimateTokens(prompt.getSystemPrompt())
            + estimateTokens(prompt.getUserPrompt())
            + historyTokens;
    return "About "
        + total
        + " tokens in total.\n\n"
        + "=== Instructions (system message, about "
        + estimateTokens(prompt.getSystemPrompt())
        + " tokens) ===\n"
        + prompt.getSystemPrompt()
        + mcpServersNote(session, metadataProvider)
        + "\n\n=== Conversation history: "
        + history.size() / 2
        + " earlier question(s) and answer(s), about "
        + historyTokens
        + " tokens ===\n\n"
        + "=== Your question with its context (about "
        + estimateTokens(prompt.getUserPrompt())
        + " tokens) ===\n"
        + prompt.getUserPrompt();
  }

  /** For the preview: which MCP servers add to the question when it is sent, or an empty text. */
  private static String mcpServersNote(
      AiAdvisorSession session, IHopMetadataProvider metadataProvider) {
    List<McpServerConnection> connections = AiMcpTools.assistantConnections(metadataProvider);
    if (connections.isEmpty()) {
      return "";
    }
    try {
      if (!canTakeTools(loadProvider(session, metadataProvider))) {
        return "";
      }
    } catch (HopException e) {
      // No provider to ask yet: the servers are named, as most providers take tools.
    }
    String names =
        connections.stream()
            .map(connection -> Const.NVL(connection.getName(), ""))
            .collect(Collectors.joining(", "));
    return "\n\n=== "
        + BaseMessages.getString(PKG, "AiAdvisorEngine.Preview.McpServers", names)
        + " ===";
  }

  /** For the preview: whether the session's provider asks for structured answers. */
  private static boolean usesStructuredAnswers(
      AiAdvisorSession session, IHopMetadataProvider metadataProvider) {
    try {
      return loadProvider(session, metadataProvider).isStructuredAnswers();
    } catch (HopException e) {
      return false;
    }
  }

  private static String messageText(ChatMessage message) {
    if (message instanceof UserMessage user && user.hasSingleText()) {
      return user.singleText();
    }
    if (message instanceof AiMessage ai) {
      return ai.text();
    }
    return "";
  }

  static boolean hasSuccessfulPriorTurn(AiAdvisorSession session) {
    return hasAnswer(session.getTurns(), session.getTurns().size() - 1);
  }

  /** Whether one of the first {@code count} turns has an answer. */
  private static boolean hasAnswer(List<AiAdvisorTurn> turns, int count) {
    for (int i = 0; i < count && i < turns.size(); i++) {
      if (!Utils.isEmpty(turns.get(i).getAssistantAdvice())) {
        return true;
      }
    }
    return false;
  }

  static List<ChatMessage> historyFrom(AiAdvisorSession session) {
    return historyFrom(session.getTurns(), session.getTurns().size() - 1);
  }

  /** The last answered turns before turn {@code end}, as chat messages. */
  static List<ChatMessage> historyFrom(List<AiAdvisorTurn> turns, int end) {
    if (end <= 0) {
      return List.of();
    }
    int from = Math.max(0, end - AiAdvisorSession.MAX_HISTORY_TURNS);
    List<ChatMessage> history = new ArrayList<>();
    for (int i = from; i < end; i++) {
      AiAdvisorTurn turn = turns.get(i);
      if (!Utils.isEmpty(turn.getUserPrompt()) && !Utils.isEmpty(turn.getAssistantAdvice())) {
        history.add(new UserMessage(turn.getUserPrompt()));
        history.add(new AiMessage(answerForHistory(turn)));
      }
    }
    return history;
  }
}
