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

import dev.langchain4j.exception.ModelNotFoundException;
import java.util.regex.Pattern;
import org.apache.hop.core.util.Utils;

/**
 * Recognises a call that failed because the provider does not know the model, and explains it.
 * Providers retire models every few months, and the raw error ({@code 404}, {@code
 * not_found_error}) does not say which model or what to do about it.
 */
public final class ModelNotFound {

  /*
   * What providers send back for an unknown model:
   *   OpenAI       404 {"error":{"code":"model_not_found", ...}}
   *   Anthropic    404 {"type":"error","error":{"type":"not_found_error","message":"model: x"}}
   *   Mistral      400 {"type":"invalid_model", "message":"Invalid model: x"}
   *   Ollama       404 {"error":"model \"x\" not found, try pulling it first"}
   *   Gemini       404 "models/x is not found for API version v1beta"
   */
  private static final Pattern MODEL_NOT_FOUND =
      Pattern.compile(
          "model_not_found|invalid_model|invalid model"
              + "|not_found_error[^}]{0,200}model"
              + "|model[^\\n]{0,120}?\\bnot found"
              + "|models/\\S+ is not found",
          Pattern.CASE_INSENSITIVE);

  private ModelNotFound() {}

  /** Whether the provider refused the call because it does not know the model. */
  public static boolean isModelNotFound(Throwable throwable) {
    for (Throwable t = throwable; t != null; t = t.getCause()) {
      if (t instanceof ModelNotFoundException) {
        return true;
      }
      String message = t.getMessage();
      // Every pattern names the model, so a 404 from a wrong base URL does not match.
      if (message != null && MODEL_NOT_FOUND.matcher(message).find()) {
        return true;
      }
      if (t.getCause() == t) {
        break;
      }
    }
    return false;
  }

  /**
   * A message that names the model and says how to pick another one.
   *
   * @param modelName the model that was asked for
   * @param providerName the AI provider the model came from, or empty when it was set on the
   *     transform itself
   */
  public static String message(String modelName, String providerName) {
    String model = Utils.isEmpty(modelName) ? "?" : modelName;
    if (Utils.isEmpty(providerName)) {
      return i18n("LanguageModelChat.ModelNotFound", model);
    }
    return i18n("LanguageModelChat.ModelNotFound.Provider", model, providerName);
  }

  /**
   * The message to show for a failed call: {@link #message} when the model is unknown, the error's
   * own message otherwise.
   */
  public static String describe(Throwable throwable, String modelName, String providerName) {
    if (isModelNotFound(throwable)) {
      return message(modelName, providerName);
    }
    return throwable == null ? "" : throwable.getMessage();
  }
}
