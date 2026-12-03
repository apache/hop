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

package org.apache.hop.ai.ui;

import static org.apache.hop.ai.testing.ModelListUiSupport.deadUrl;
import static org.apache.hop.ai.testing.ModelListUiSupport.focus;
import static org.apache.hop.ai.testing.ModelListUiSupport.itemsOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.ollama;
import static org.apache.hop.ai.testing.ModelListUiSupport.onUi;
import static org.apache.hop.ai.testing.ModelListUiSupport.registerAiProviderTypes;
import static org.apache.hop.ai.testing.ModelListUiSupport.textOf;
import static org.apache.hop.ai.testing.ModelListUiSupport.waitFor;
import static org.apache.hop.ai.testing.ModelListUiSupport.waitForLoaders;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.ai.engine.AiModelCatalogTestAccess;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.testing.ModelListUiSupport.StubOllama;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** A model field lists the provider's models once it is used, without blocking the dialog. */
@Tag("uitest")
class AiModelComboLoaderUiTest extends SwtBotTestBase {

  private final IVariables variables = new Variables();

  @BeforeAll
  static void init() throws Exception {
    registerAiProviderTypes();
  }

  @BeforeEach
  void forgetEarlierLists() {
    AiModelCatalogTestAccess.clearCache();
  }

  @Test
  void clickingIntoTheFieldListsTheModelsAndKeepsWhatWasTyped() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a", "qwen-b")) {
      AiProvider provider = ollama("local", server.url(), "");
      AtomicReference<ComboVar> field = new AtomicReference<>();
      AtomicInteger modified = new AtomicInteger();
      withScene(
          shell -> {
            field.set(modelField(shell, "my-own-model"));
            field.get().addModifyListener(e -> modified.incrementAndGet());
            AiModelComboLoader.attachProvider(field.get(), () -> provider, variables);
          },
          bot -> {
            assertEquals(0, server.requests(), "opening the dialog asks the provider nothing");
            assertTrue(itemsOf(field.get()).isEmpty());

            focus(field.get());
            waitFor(() -> itemsOf(field.get()).contains("qwen-b"), "the models are listed");

            assertEquals(List.of("qwen-a", "qwen-b"), itemsOf(field.get()));
            assertEquals("my-own-model", textOf(field.get()));
            assertEquals(0, modified.get(), "listing the models does not change the transform");
          });
    }
  }

  /** The AI Assistant's Model field is a plain combo; setting all its items would clear it. */
  @Test
  void aPlainComboKeepsWhatWasTypedToo() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a", "qwen-b")) {
      AiProvider provider = ollama("local", server.url(), "");
      AtomicReference<Combo> field = new AtomicReference<>();
      AtomicInteger modified = new AtomicInteger();
      withScene(
          shell -> {
            shell.setLayout(new FillLayout());
            shell.setSize(400, 80);
            field.set(new Combo(shell, SWT.BORDER));
            field.get().setText("my-own-model");
            field.get().addListener(SWT.Modify, e -> modified.incrementAndGet());
            AiModelComboLoader.attachProvider(field.get(), () -> provider, variables);
          },
          bot -> {
            focus(field.get());
            waitFor(() -> itemsOf(field.get()).contains("qwen-b"), "the models are listed");
            assertEquals("my-own-model", textOf(field.get()));
            assertEquals(0, modified.get(), "listing the models does not change the session");
          });
    }
  }

  @Test
  void aListFetchedEarlierIsThereAtOnceAndNotFetchedAgain() throws Exception {
    try (StubOllama server = new StubOllama("qwen-a")) {
      AiProvider provider = ollama("local", server.url(), "");
      AtomicReference<ComboVar> first = new AtomicReference<>();
      withScene(
          shell -> {
            first.set(modelField(shell, ""));
            AiModelComboLoader.attachProvider(first.get(), () -> provider, variables);
          },
          bot -> {
            focus(first.get());
            waitFor(() -> itemsOf(first.get()).contains("qwen-a"), "the models are listed");
          });
      assertEquals(1, server.requests());

      AtomicReference<ComboVar> second = new AtomicReference<>();
      withScene(
          shell -> {
            second.set(modelField(shell, ""));
            AiModelComboLoader.attachProvider(second.get(), () -> provider, variables);
          },
          bot -> {
            assertEquals(List.of("qwen-a"), itemsOf(second.get()), "shown when the dialog opens");
            focus(second.get());
            waitForLoaders();
          });
      assertEquals(1, server.requests(), "the provider is asked once per session");
    }
  }

  @Test
  void aProviderThatCannotBeReachedLeavesTheFieldAsItWas() throws Exception {
    AiProvider provider = ollama("down", deadUrl(), "");
    AtomicReference<ComboVar> field = new AtomicReference<>();
    AtomicReference<Shell> scene = new AtomicReference<>();
    withScene(
        shell -> {
          scene.set(shell);
          field.set(modelField(shell, "typed-model"));
          AiModelComboLoader.attachProvider(field.get(), () -> provider, variables);
        },
        bot -> {
          int shells = onUi(() -> scene.get().getDisplay().getShells().length);
          focus(field.get());
          waitForLoaders();

          assertEquals("typed-model", textOf(field.get()));
          assertTrue(itemsOf(field.get()).isEmpty());
          assertTrue(onUi(() -> field.get().getCComboWidget().getEnabled()));
          assertEquals(
              shells, onUi(() -> scene.get().getDisplay().getShells().length), "no error dialog");
        });
  }

  @Test
  void anotherUrlOrKeyIsAskedAgain() throws Exception {
    try (StubOllama first = new StubOllama("first-model");
        StubOllama second = new StubOllama("second-model")) {
      AtomicReference<AiProvider> provider =
          new AtomicReference<>(ollama("local", first.url(), ""));
      AtomicReference<ComboVar> field = new AtomicReference<>();
      withScene(
          shell -> {
            field.set(modelField(shell, ""));
            AiModelComboLoader.attachProvider(field.get(), provider::get, variables);
          },
          bot -> {
            focus(field.get());
            waitFor(() -> itemsOf(field.get()).contains("first-model"), "the first list");

            // What the AI provider editor hands over after the URL was corrected.
            provider.set(ollama("local", second.url(), ""));
            focus(field.get());
            waitFor(() -> itemsOf(field.get()).contains("second-model"), "the second list");
            assertFalse(itemsOf(field.get()).contains("first-model"));
          });
      assertEquals(1, first.requests());
      assertEquals(1, second.requests());
    }
  }

  private ComboVar modelField(Shell shell, String text) {
    shell.setLayout(new FillLayout());
    shell.setSize(400, 80);
    ComboVar field = new ComboVar(variables, shell, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    field.setText(text);
    return field;
  }
}
