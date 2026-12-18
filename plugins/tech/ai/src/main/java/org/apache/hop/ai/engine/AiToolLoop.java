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

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.ToolExecutionResultMessage;
import dev.langchain4j.exception.InvalidRequestException;
import dev.langchain4j.exception.UnsupportedFeatureException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.request.ResponseFormat;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import dev.langchain4j.service.tool.ToolExecutionResult;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.hop.ai.session.AiAdvisorToolCall;
import org.apache.hop.ai.session.AiAdvisorToolCall.Outcome;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.i18n.BaseMessages;

/**
 * Asks a question with MCP tools on offer: while the model asks for tool calls, they are run and
 * their results sent back, until it answers. The number of calls per question and the size of each
 * result are limited. Tools that aren't marked read-only run only when the user allows it.
 */
final class AiToolLoop {

  private static final Class<?> PKG = AiToolLoop.class;

  /** Rounds the model gets, once the calls are used up, to answer with what it has. */
  static final int ROUNDS_AFTER_LIMIT = 2;

  /** Length of the argument summary in the conversation. */
  static final int ARGUMENT_SUMMARY_LENGTH = 160;

  /**
   * Thrown when the model or provider refuses a request with tools before any tool ran. The
   * question is then asked as without tools.
   */
  static final class ToolsRefusedException extends HopException {
    private final boolean noTools;

    ToolsRefusedException(Throwable cause, boolean noTools) {
      super(cause.getMessage(), cause);
      this.noTools = noTools;
    }

    /**
     * Whether the error says the model has no tools, so later questions to it go without them. An
     * invalid request for another reason (a context that is too long, a bad parameter) only affects
     * this question.
     */
    boolean noTools() {
      return noTools;
    }
  }

  /** The answer, and whether it was held to the response format. */
  record Answer(AiChatResult result, boolean formatted) {}

  private final ChatModel model;
  private final String modelName;
  private final String providerName;
  private final AiMcpTools tools;
  private final int maxCalls;
  private final int maxResultChars;
  private final IAiToolCallHandler handler;
  private final BooleanSupplier cancelled;

  AiToolLoop(
      ChatModel model,
      String modelName,
      String providerName,
      AiMcpTools tools,
      int maxCalls,
      int maxResultChars,
      IAiToolCallHandler handler,
      BooleanSupplier cancelled) {
    this.model = model;
    this.modelName = modelName;
    this.providerName = providerName;
    this.tools = tools;
    this.maxCalls = maxCalls;
    this.maxResultChars = maxResultChars;
    this.handler = handler == null ? IAiToolCallHandler.NONE : handler;
    this.cancelled = cancelled == null ? () -> false : cancelled;
  }

  /**
   * @param messages the system message, the history and the question
   * @param format the response format to hold the answer to, or null
   * @param plainSystemMessage the system message to use when the provider refuses the format
   */
  Answer run(List<ChatMessage> messages, ResponseFormat format, SystemMessage plainSystemMessage)
      throws HopException {
    List<ChatMessage> conversation = new ArrayList<>(messages);
    ResponseFormat responseFormat = format;
    int calls = 0;
    int roundsAfterLimit = 0;
    Integer inputTokens = null;
    Integer outputTokens = null;
    long durationMs = 0;
    while (true) {
      checkCancelled();
      long started = System.nanoTime();
      ChatResponse response;
      try {
        response = model.chat(request(conversation, responseFormat));
      } catch (RuntimeException e) {
        if (responseFormat != null && AiAdvisorEngine.schemaRefused(e)) {
          // The provider takes tools but not the schema: go on without it, as without tools.
          responseFormat = null;
          if (calls == 0 && plainSystemMessage != null && !conversation.isEmpty()) {
            conversation.set(0, plainSystemMessage);
          }
          continue;
        }
        if (calls == 0 && toolsRefused(e)) {
          throw new ToolsRefusedException(e, noTools(e));
        }
        throw AiChatFactory.requestFailed(e, modelName, providerName);
      }
      durationMs += TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
      TokenUsage usage = response != null ? response.tokenUsage() : null;
      if (usage != null) {
        inputTokens = sum(inputTokens, usage.inputTokenCount());
        outputTokens = sum(outputTokens, usage.outputTokenCount());
      }
      AiMessage message = response != null ? response.aiMessage() : null;
      String text = message != null ? Const.NVL(message.text(), "") : "";
      if (message == null || !message.hasToolExecutionRequests()) {
        return answer(text, inputTokens, outputTokens, durationMs, responseFormat != null);
      }
      if (calls >= maxCalls && ++roundsAfterLimit > ROUNDS_AFTER_LIMIT) {
        // The model keeps asking for tools: give what it wrote, or say it didn't answer.
        if (text.isBlank()) {
          text =
              BaseMessages.getString(PKG, "AiToolLoop.NoAnswerAfterLimit", Integer.toString(calls));
        }
        return answer(text, inputTokens, outputTokens, durationMs, false);
      }
      conversation.add(message);
      for (ToolExecutionRequest request : message.toolExecutionRequests()) {
        checkCancelled();
        String result;
        if (calls >= maxCalls) {
          result =
              BaseMessages.getString(PKG, "AiToolLoop.LimitReached", Integer.toString(maxCalls));
          handler.called(call(null, request, Outcome.LIMIT, ""));
        } else {
          calls++;
          result = callTool(request);
        }
        conversation.add(ToolExecutionResultMessage.from(request, result));
      }
    }
  }

  /** Run one call and return the text for the model. */
  private String callTool(ToolExecutionRequest request) {
    AiMcpTools.Tool tool = tools.tool(request.name());
    if (tool == null) {
      handler.called(call(null, request, Outcome.UNKNOWN, ""));
      return BaseMessages.getString(PKG, "AiToolLoop.UnknownTool", request.name());
    }
    if (!tool.readOnly()
        && !handler.approve(tool.connectionName(), request.name(), request.arguments())) {
      handler.called(call(tool, request, Outcome.DENIED, ""));
      return BaseMessages.getString(PKG, "AiToolLoop.Denied", request.name());
    }
    try {
      ToolExecutionResult result = AiMcpTools.execute(tool, request);
      String text = cut(Const.NVL(result.resultText(), ""), maxResultChars);
      if (result.isError()) {
        handler.called(call(tool, request, Outcome.FAILED, summary(text)));
        return BaseMessages.getString(PKG, "AiToolLoop.ToolError", text);
      }
      handler.called(call(tool, request, Outcome.OK, ""));
      return text;
    } catch (RuntimeException e) {
      String problem = AiMcpTools.message(e);
      handler.called(call(tool, request, Outcome.FAILED, summary(problem)));
      return BaseMessages.getString(PKG, "AiToolLoop.ToolError", problem);
    }
  }

  private ChatRequest request(List<ChatMessage> conversation, ResponseFormat format) {
    ChatRequest.Builder builder =
        ChatRequest.builder().messages(conversation).toolSpecifications(tools.specifications());
    if (format != null) {
      builder.responseFormat(format);
    }
    return builder.build();
  }

  private void checkCancelled() throws HopException {
    if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
      throw new HopException(BaseMessages.getString(PKG, "AiToolLoop.Cancelled"));
    }
  }

  /**
   * Whether a failed first request may have failed on the tools: the provider calls the request
   * invalid or unsupported. The question is then asked again as without tools.
   */
  static boolean toolsRefused(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof InvalidRequestException
          || cause instanceof UnsupportedFeatureException) {
        return true;
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  /**
   * Whether a failed request says the model or provider has no tools: an unsupported feature, or an
   * invalid request whose message is about tools or function calling.
   */
  static boolean noTools(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof UnsupportedFeatureException) {
        return true;
      }
      if (cause instanceof InvalidRequestException) {
        String message = Const.NVL(cause.getMessage(), "").toLowerCase(Locale.ROOT);
        if (message.contains("tool") || message.contains("function")) {
          return true;
        }
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  private static AiAdvisorToolCall call(
      AiMcpTools.Tool tool, ToolExecutionRequest request, Outcome outcome, String message) {
    return new AiAdvisorToolCall(
        tool != null ? tool.connectionName() : "",
        Const.NVL(request.name(), ""),
        summary(request.arguments()),
        outcome,
        message);
  }

  /** The text on one line, shortened. */
  static String summary(String text) {
    String line = Const.NVL(text, "").replaceAll("\\s+", " ").trim();
    if (line.length() <= ARGUMENT_SUMMARY_LENGTH) {
      return line;
    }
    return line.substring(0, ARGUMENT_SUMMARY_LENGTH - 1) + "…";
  }

  /** The result as sent to the model: at most the configured number of characters. */
  static String cut(String text, int maxChars) {
    if (text.length() <= maxChars) {
      return text;
    }
    return text.substring(0, maxChars)
        + "\n"
        + BaseMessages.getString(PKG, "AiToolLoop.ResultCut", Integer.toString(maxChars));
  }

  private static AiToolLoop.Answer answer(
      String text, Integer inputTokens, Integer outputTokens, long durationMs, boolean formatted) {
    return new Answer(
        new AiChatResult(
            text,
            AiChatFactory.positive(inputTokens),
            AiChatFactory.positive(outputTokens),
            durationMs),
        formatted);
  }

  private static Integer sum(Integer a, Integer b) {
    if (a == null) {
      return b;
    }
    return b == null ? a : a + b;
  }
}
