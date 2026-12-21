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

# Language Model Chat prompt template integration tests

The Language Model Chat transform can resolve `{{field:name}}` placeholders in the prompt text of
every row, but only when the pipeline author enables "Resolve placeholders in prompt": the input
field holds row data, and row data is not evaluated as a template by default. These tests check
the resolution end to end in the transform's mock mode: no model is called, and with chat json
output `llm_output` holds the exact prompt that would have been sent, so a pipeline can compare it
with the expected text. No Ollama container, stub or API key is needed, so this project runs in
the standard suite.

## Running

```
./run-tests-docker.sh PROJECT_NAME=languagemodelchat-prompt-templates
```

There is no project compose file: the project runs on `integration-tests-base.yaml` like any
service-free project.

## What is checked

| Test | Covers |
|---|---|
| `0001-prompt-templates` | With placeholder resolution enabled: `{{field:text1}}` and `{{field:text2}}` in one prompt; a null field becoming empty; an Integer field through its ValueMeta string conversion; single-pass resolution (a field value containing `{{field:...}}` stays literal); `\{{` escaping a literal brace; `\\{{` being a literal backslash followed by a placeholder; whitespace around the keyword and name being ignored; a stray `{{` not swallowing a later placeholder; `{{{field:...}}}` still matching; other `{{...}}` shapes such as `{{file:...}}` staying literal; and `${VAR}` variables staying literal in row data. Each row compares `llm_output` with its expected text through Filter rows; a mismatch routes to Abort. |
| `0002-unknown-field` | With placeholder resolution enabled, a placeholder naming an unknown field: the row must go down the error hop (any row on the normal output aborts), and the rejection message must name the field (a message that does not aborts). |
| `0003-placeholders-off-by-default` | At the transform defaults, placeholder resolution is off: a prompt containing `{{field:text1}}` reaches the model unchanged. A prompt that was templated anyway fails the check. |

The unit tests in `PromptTemplateTest` and `LanguageModelChatPromptTemplateTest` cover the same
rules without a pipeline; these tests prove the wiring inside a real pipeline run.
