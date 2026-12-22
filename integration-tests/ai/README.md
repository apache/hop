<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# AI integration tests

Tests for the transforms that call an AI model. They share one Ollama container, defined in
`docker/integration-tests/integration-tests-ai.yaml`, because the image is large and standing up
one container per transform would pay for it several times over.

Run them with:

    ./run-tests-docker.sh PROJECT_NAME=ai INCLUDE_DISABLED=true

They are disabled by default: the image and the model pulls are too expensive for every run of the
standard suite. See `disabled.txt`.

## Adding a test

1. Add a `main-000N-<name>.hwf` and the pipelines it drives. Each `main-*.hwf` is reported as its
   own test.
2. If it needs a model the container does not pull yet, add a `ollama pull` line to the compose
   file and extend the healthcheck so the test container waits for it.
3. Models are reached over compose DNS at `ollama:11434`. The `ai-provider` metadata objects in
   `metadata/ai-provider` point there.

## What each test covers

| Test | Covers |
|---|---|
| `0001-embed-text` | The Embed text transform against `nomic-embed-text`: the vector width, the model name on the row, and that an embedding comes back. The vector values themselves vary per call, so they are not compared. |
| `0004-embed-blank-text` | Embed text with empty and whitespace-only values (spaces, tab and newline, no-break spaces, a narrow no-break space, a zero-width space) in the same batch as real text: those rows pass through without an embedding, the others get one, and no row is lost. |
| `0005-thinking` | Language Model Chat against the thinking model `qwen3:0.6b` with Thinking Off and On. Ollama counts reasoning tokens as output, so Off must answer in under 64 output tokens and On must use more than Off; if `think` did not reach Ollama both counts would be the same at temperature 0. The answer with Off must not contain `<think>`. |
| `0006-structured-extract-thinking-off` | Structured extract with `qwen3:0.6b` through the `ollama-thinking-off` AI provider: a thinking model held to a JSON schema with Thinking Off must still return both required fields. It cannot show that `think` was sent, since Structured extract reports no token counts and the JSON comes back either way; `StructuredExtractThinkingTest` checks the flag on this request. |
| `0007-model-choice` | Language Model Chat through the `ollama-retired-model` AI provider, whose model Ollama does not serve, as happens when a vendor retires a model. With the transform's *Model* set to `qwen2.5-hop-it` it must answer; without it the output must be an `ERROR` that names the model and the provider and says to use Refresh models, not a raw 404. The provider has no temperature, so none is sent. Run on its own (`TEST_FILTER=main-0007-model-choice`) it gets a JVM of its own, where Language Model Chat is the first AI transform: that checks it still finds the AI plugin. |
| `0008-dialog-template` | Language Model Chat with a dialog-level prompt template and system prompt on `qwen2.5-hop-it`: the template on the Prompt tab is the prompt for the row with the input field empty, `{{field:title}}`/`{{field:body}}` resolve without the opt-in checkbox, and the system prompt goes out first. The checks require no ERROR finish, an input token count above 150 (only reachable when the long document body was inserted into the prompt) and a non-empty answer. |
