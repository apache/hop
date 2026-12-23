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
field holds row data, and row data is not evaluated as a template by default. A dialog-level prompt
template is author-written, so it always resolves placeholders and `${VAR}` variables, and a system
prompt can be sent before the prompt. These tests check the resolution end to end in the
transform's mock mode: no model is called, and with chat json output `llm_output` holds the exact
messages that would have been sent, so a pipeline can compare them with the expected text. No
Ollama container, stub or API key is needed, so this project runs in the standard suite.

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
| `0004-dialog-template` | With a dialog-level prompt template set, the template is the prompt for every row and the input field is left empty (the rows carry no prompt field). The author-written template resolves `{{field:...}}` placeholders and `${LMC_GREETING}` without the opt-in checkbox, and the system prompt goes out as a system message before the prompt with `${LMC_STYLE}` resolved. The expected text spans the system and user messages, so their order is checked too. The two variables come from `dev-env-config.json`, which the suite runs with (`-e dev`). |
| `0005-file-reference` | With a dialog-level prompt template containing a `{{file:...}}` reference: the literal path `${PROJECT_HOME}/files/article.txt` resolves its variable, the file is read through Hop VFS, and its text joins the prompt in `llm_output`. Both rows read the same file with *Cache file content* enabled, exercising the cache; *Maximum file size* and *File encoding* are set explicitly. Row-field references and image attachments are covered by the unit tests. |
| `0006-file-field` | With the input field as prompt and a *File field*: Get variables fills the field with `${PROJECT_HOME}/files/article.txt` (row values are taken as they are, so the path is resolved before the transform), *Send the file as* is *Auto*, so the `.txt` file is read through Hop VFS and sent as text after the prompt, and `llm_output` holds both the prompt and the document text. Both rows read the same file with *Cache file content* enabled. The order of prompt and file, images, PDF files and an empty file field are covered by the unit tests. |

The unit tests in `PromptTemplateTest` and `LanguageModelChatPromptTemplateTest` cover the same
rules without a pipeline; these tests prove the wiring inside a real pipeline run.
