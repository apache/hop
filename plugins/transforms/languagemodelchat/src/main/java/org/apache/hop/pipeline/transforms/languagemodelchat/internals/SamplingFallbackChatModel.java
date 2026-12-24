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

package org.apache.hop.pipeline.transforms.languagemodelchat.internals;

import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ui.i18nUtil.i18n;

import dev.langchain4j.model.ModelProvider;
import dev.langchain4j.model.chat.Capability;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.ChatRequestOptions;
import dev.langchain4j.model.chat.listener.ChatModelListener;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.request.ChatRequestParameters;
import dev.langchain4j.model.chat.response.ChatResponse;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.apache.hop.core.logging.ILogChannel;

/**
 * A chat model that is asked again without {@code temperature}, {@code top_p} and {@code top_k}
 * when the provider rejects them for the model.
 *
 * <p>Providers stop accepting sampling parameters model by model: Anthropic's {@code
 * claude-opus-4-7} answers "`temperature` is deprecated for this model", OpenAI's reasoning models
 * accept no temperature but the default, and from Anthropic API version {@code 2026-10-21} on, no
 * model accepts them. No provider reports this in its model list, so Hop finds out from the first
 * refusal. The model is then remembered for the rest of the Hop session, so later calls leave the
 * parameters out from the start.
 */
public final class SamplingFallbackChatModel implements ChatModel {

  /*
   * What providers send back:
   *   Anthropic   400 "`temperature` is deprecated for this model."
   *   OpenAI      400 "Unsupported parameter: 'temperature' is not supported with this model."
   *               400 "Unsupported value: 'temperature' does not support 0.3 with this model."
   * The parameter and the refusal are matched together, so an error that only mentions a
   * temperature, such as a value out of range, does not drop it.
   */
  private static final Pattern SAMPLING_REJECTED =
      Pattern.compile(
          "(temperature|top_p|top_k|topP|topK)\\W{0,3}"
              + "(is |are )?(deprecated|not supported|unsupported|does not support|removed"
              + "|not allowed|is not permitted)"
              + "|unsupported (parameter|value)\\W{0,3}\\W?(temperature|top_p|top_k)",
          Pattern.CASE_INSENSITIVE);

  /** Model type and name of the models that rejected the sampling parameters. */
  private static final Set<String> MODELS_WITHOUT_SAMPLING = ConcurrentHashMap.newKeySet();

  private final String key;
  private final String modelName;
  private final Supplier<ChatModel> withoutSampling;
  private final ILogChannel log;

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private volatile ChatModel delegate;

  private SamplingFallbackChatModel(
      String key,
      String modelName,
      ChatModel delegate,
      Supplier<ChatModel> withoutSampling,
      ILogChannel log) {
    this.key = key;
    this.modelName = modelName;
    this.delegate = delegate;
    this.withoutSampling = withoutSampling;
    this.log = log;
  }

  /**
   * @param modelType the provider type, such as {@code ANTHROPIC}, so that the same model name at
   *     two providers is told apart
   * @param model the model as built, with the sampling parameters that were configured
   * @param withoutSampling builds the same model without them
   * @param log where to say that the parameters were left out; may be null
   */
  public static ChatModel wrap(
      String modelType,
      String modelName,
      ChatModel model,
      Supplier<ChatModel> withoutSampling,
      ILogChannel log) {
    return new SamplingFallbackChatModel(
        key(modelType, modelName), modelName, model, withoutSampling, log);
  }

  /**
   * Whether this model rejected the sampling parameters earlier in this Hop session, so a new model
   * can be built without them.
   */
  public static boolean rejectsSampling(String modelType, String modelName) {
    return MODELS_WITHOUT_SAMPLING.contains(key(modelType, modelName));
  }

  /** Whether the provider refused the call because of a sampling parameter. */
  public static boolean isSamplingRejected(Throwable throwable) {
    for (Throwable t = throwable; t != null; t = t.getCause()) {
      String message = t.getMessage();
      if (message != null && SAMPLING_REJECTED.matcher(message).find()) {
        return true;
      }
      if (t.getCause() == t) {
        break;
      }
    }
    return false;
  }

  static void forgetAll() {
    MODELS_WITHOUT_SAMPLING.clear();
  }

  private static String key(String modelType, String modelName) {
    return modelType + "|" + modelName;
  }

  @Override
  public ChatResponse chat(ChatRequest request) {
    ChatModel model = delegate;
    try {
      return model.chat(request);
    } catch (RuntimeException e) {
      if (!retryWithoutSampling(model, e)) {
        throw e;
      }
      return delegate.chat(request);
    }
  }

  @Override
  public ChatResponse chat(ChatRequest request, ChatRequestOptions options) {
    ChatModel model = delegate;
    try {
      return model.chat(request, options);
    } catch (RuntimeException e) {
      if (!retryWithoutSampling(model, e)) {
        throw e;
      }
      return delegate.chat(request, options);
    }
  }

  @Override
  public ChatResponse doChat(ChatRequest request) {
    return chat(request);
  }

  /**
   * Switch to the model without sampling parameters, once.
   *
   * @return whether to ask again
   */
  private synchronized boolean retryWithoutSampling(ChatModel failed, RuntimeException e) {
    if (failed != delegate) {
      // Another thread switched already.
      return true;
    }
    if (withoutSampling == null || !isSamplingRejected(e)) {
      return false;
    }
    if (MODELS_WITHOUT_SAMPLING.add(key) && log != null) {
      log.logBasic(i18n("LanguageModelChat.SamplingParametersDropped", modelName));
    }
    ChatModel replacement = withoutSampling.get();
    if (replacement == null) {
      return false;
    }
    delegate = replacement;
    return true;
  }

  @Override
  public ChatRequestParameters defaultRequestParameters() {
    return delegate.defaultRequestParameters();
  }

  @Override
  public List<ChatModelListener> listeners() {
    return delegate.listeners();
  }

  @Override
  public ModelProvider provider() {
    return delegate.provider();
  }

  @Override
  public Set<Capability> supportedCapabilities() {
    return delegate.supportedCapabilities();
  }
}
