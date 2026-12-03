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

/**
 * What a provider reports about one of its models, where it reports anything. Only Anthropic's
 * Models API does so far. A null field is not known, and Hop then behaves as it would without it.
 *
 * @param name the model id
 * @param structuredOutputs whether the model can be held to a JSON schema
 * @param maxOutputTokens the largest output limit the model accepts
 * @param lifecycle {@code active}, {@code deprecated} or {@code retired}
 * @param retiresAt when a deprecated model is retired, as the provider wrote it
 */
public record AiModelInfo(
    String name,
    Boolean structuredOutputs,
    Integer maxOutputTokens,
    String lifecycle,
    String retiresAt) {

  public static final String DEPRECATED = "deprecated";
  public static final String RETIRED = "retired";

  /** Whether the provider is retiring the model, or already did. */
  public boolean isRetiring() {
    return DEPRECATED.equals(lifecycle) || RETIRED.equals(lifecycle);
  }
}
