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

package org.apache.hop.ai.testing;

import static org.junit.jupiter.api.Assertions.fail;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.provider.AiProviderPlugin;
import org.apache.hop.ai.provider.AiProviderPluginType;
import org.apache.hop.ai.providers.AnthropicProvider;
import org.apache.hop.ai.providers.OllamaProvider;
import org.apache.hop.ai.providers.OpenAiProvider;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.TextVar;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;

/** What the model list UI tests share: a stub Ollama server and helpers for model fields. */
public final class ModelListUiSupport {

  /** The name of the thread that fetches a model list, see {@code AiModelComboLoader}. */
  private static final String LOADER_THREAD = "Hop AI model list";

  private ModelListUiSupport() {}

  /** An Ollama server that answers {@code /api/tags} with a fixed list and counts the requests. */
  public static final class StubOllama implements AutoCloseable {
    private final HttpServer server;
    private final AtomicInteger requests = new AtomicInteger();

    public StubOllama(String... models) throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      String body =
          Arrays.stream(models)
              .map(model -> "{\"name\":\"" + model + "\"}")
              .collect(Collectors.joining(",", "{\"models\":[", "]}"));
      server.createContext(
          "/api/tags",
          exchange -> {
            requests.incrementAndGet();
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(bytes);
            }
          });
      server.start();
    }

    public String url() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    public int requests() {
      return requests.get();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  /** A URL nothing listens on: the port of a server that was started and stopped again. */
  public static String deadUrl() throws IOException {
    StubOllama stub = new StubOllama();
    String url = stub.url();
    stub.close();
    return url;
  }

  /**
   * Register the provider types the editor offers. The SWTBot base initialises the plugin registry
   * again for every test class, so call this from the test class's own {@code @BeforeAll}.
   */
  public static void registerAiProviderTypes() throws HopException {
    PluginRegistry registry = PluginRegistry.getInstance();
    PluginRegistry.addPluginType(AiProviderPluginType.getInstance());
    for (Class<?> type :
        List.of(OllamaProvider.class, OpenAiProvider.class, AnthropicProvider.class)) {
      if (registry.findPluginWithId(
              AiProviderPluginType.class, type.getAnnotation(AiProviderPlugin.class).id())
          == null) {
        registry.registerPluginClass(
            type.getName(), AiProviderPluginType.class, AiProviderPlugin.class);
      }
    }
  }

  /**
   * Register the annotated widgets of {@code type} the way the GuiPluginType scan does: the test
   * JVM does not always run that scan.
   */
  public static void registerGuiWidgets(Class<?> type, String parentId) {
    GuiRegistry registry = GuiRegistry.getInstance();
    if (registry.findGuiElements(type.getName(), parentId) != null) {
      return;
    }
    for (Field field : type.getDeclaredFields()) {
      GuiWidgetElement element = field.getAnnotation(GuiWidgetElement.class);
      if (element != null) {
        registry.addGuiWidgetElement(type.getName(), element, field);
      }
    }
  }

  /** A saved Ollama provider at {@code url}, with or without a model of its own. */
  public static AiProvider ollama(String name, String url, String model) {
    AiProvider provider = new AiProvider();
    provider.setName(name);
    try {
      provider.setProviderType("ollama");
    } catch (HopException e) {
      throw new IllegalStateException("The Ollama provider type is not registered", e);
    }
    provider.setBaseUrl(url);
    provider.setModelName(model);
    provider.setTimeoutSeconds("5");
    return provider;
  }

  public static <T> T onUi(Supplier<T> supplier) {
    AtomicReference<T> result = new AtomicReference<>();
    Display.getDefault().syncExec(() -> result.set(supplier.get()));
    return result.get();
  }

  public static void runOnUi(Runnable runnable) {
    Display.getDefault().syncExec(runnable);
  }

  /** Wait, off the UI thread, until {@code condition} holds on the UI thread. */
  public static void waitFor(BooleanSupplier condition, String what) {
    long deadline = System.currentTimeMillis() + 15_000;
    while (System.currentTimeMillis() < deadline) {
      if (Boolean.TRUE.equals(onUi(condition::getAsBoolean))) {
        return;
      }
      sleep(50);
    }
    fail("Timed out waiting until " + what);
  }

  /** Wait until no model list is being fetched any more. */
  public static void waitForLoaders() {
    long deadline = System.currentTimeMillis() + 15_000;
    while (System.currentTimeMillis() < deadline) {
      boolean busy =
          Thread.getAllStackTraces().keySet().stream()
              .anyMatch(thread -> LOADER_THREAD.equals(thread.getName()) && thread.isAlive());
      if (!busy) {
        // Let the list the thread handed over reach the combo.
        runOnUi(() -> {});
        return;
      }
      sleep(50);
    }
    fail("A model list was still being fetched after 15 seconds");
  }

  /** What a user's click into the field does: the model list loads on the focus event. */
  public static void focus(Control field) {
    runOnUi(
        () -> {
          Control target = field instanceof ComboVar comboVar ? comboVar.getCComboWidget() : field;
          target.notifyListeners(SWT.FocusIn, new Event());
        });
  }

  public static String textOf(Control field) {
    return onUi(
        () -> {
          if (field instanceof ComboVar comboVar) {
            return Const.NVL(comboVar.getText(), "");
          }
          if (field instanceof Combo combo) {
            return combo.getText();
          }
          if (field instanceof CCombo combo) {
            return combo.getText();
          }
          throw new IllegalArgumentException("Not a model field: " + field);
        });
  }

  /** Type into a model field, or into a text field such as the base URL. */
  public static void setText(Control field, String text) {
    runOnUi(
        () -> {
          if (field instanceof ComboVar comboVar) {
            comboVar.setText(text);
          } else if (field instanceof TextVar textVar) {
            textVar.setText(text);
          } else if (field instanceof Combo combo) {
            combo.setText(text);
          } else if (field instanceof CCombo combo) {
            combo.setText(text);
          } else {
            throw new IllegalArgumentException("Not a model field: " + field);
          }
        });
  }

  public static List<String> itemsOf(Control field) {
    return onUi(
        () -> {
          if (field instanceof ComboVar comboVar) {
            return List.of(comboVar.getItems());
          }
          if (field instanceof Combo combo) {
            return List.of(combo.getItems());
          }
          if (field instanceof CCombo combo) {
            return List.of(combo.getItems());
          }
          throw new IllegalArgumentException("Not a model field: " + field);
        });
  }

  public static <T extends Control> List<T> findAll(Composite parent, Class<T> type) {
    List<T> found = new ArrayList<>();
    for (Control child : parent.getChildren()) {
      if (type.isInstance(child)) {
        found.add(type.cast(child));
      }
      if (child instanceof Composite composite) {
        found.addAll(findAll(composite, type));
      }
    }
    return found;
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
