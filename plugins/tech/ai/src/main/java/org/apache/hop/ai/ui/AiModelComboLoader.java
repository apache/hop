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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.apache.hop.ai.engine.AiModelCatalog;
import org.apache.hop.ai.engine.AiProviderLoader;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.ui.core.widget.ComboVar;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;

/**
 * Fills a model combo with the models an AI provider serves, from the provider itself.
 *
 * <p>Opening a dialog does not contact the provider: the combo starts with the models already
 * listed in this Hop session ({@link AiModelCatalog#cachedModelNames}). The live list is fetched in
 * the background the first time the combo gets the focus, and again when the provider changes. A
 * provider that cannot be reached leaves the combo as it is; the field stays free text, so a model
 * the list does not show can still be typed.
 */
public final class AiModelComboLoader {

  private final Control combo;
  private final Supplier<AiProvider> providerSupplier;
  private final IVariables variables;

  /**
   * The provider type, URL and key the combo was last filled for, so the provider is asked again
   * once one of them changes, for example after a wrong key is corrected.
   */
  private String loadedFor;

  private AiModelComboLoader(
      Control combo, Supplier<AiProvider> providerSupplier, IVariables variables) {
    this.combo = combo;
    this.providerSupplier = providerSupplier;
    this.variables = variables;
  }

  /**
   * Fill {@code combo} with the models of the AI provider whose name {@code providerName} returns.
   *
   * <p>Language Model Chat calls this by reflection, so keep the signature.
   *
   * @param combo a {@link Combo} or {@link ComboVar}
   * @param providerName returns the name the provider field holds now; it may hold a variable
   */
  public static void attach(
      Control combo,
      Supplier<String> providerName,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    attachByName(combo, providerName, variables, () -> metadataProvider);
  }

  /**
   * As {@link #attach}, for a place where the metadata provider changes, such as the AI Assistant,
   * which follows the project that is open.
   */
  public static void attachByName(
      Control combo,
      Supplier<String> providerName,
      IVariables variables,
      Supplier<IHopMetadataProvider> metadataProvider) {
    attachProvider(
        combo,
        () -> {
          String name = variables.resolve(Const.NVL(providerName.get(), ""));
          IHopMetadataProvider provider = metadataProvider.get();
          if (Utils.isEmpty(name) || provider == null) {
            return null;
          }
          try {
            return AiProviderLoader.load(name, provider);
          } catch (Exception e) {
            return null;
          }
        },
        variables);
  }

  /**
   * Fill {@code combo} with the models of the provider {@code provider} returns. The supplier runs
   * on the UI thread, so it may read widgets, as the AI provider editor does for a provider that is
   * not saved yet.
   */
  public static void attachProvider(
      Control combo, Supplier<AiProvider> provider, IVariables variables) {
    if (combo == null || combo.isDisposed()) {
      return;
    }
    AiModelComboLoader loader = new AiModelComboLoader(combo, provider, variables);
    loader.showCached();
    combo.addListener(SWT.FocusIn, e -> loader.load());
  }

  /** Put the models listed earlier in this session in the combo, without contacting anyone. */
  private void showCached() {
    AiProvider provider = providerSupplier.get();
    if (provider != null) {
      setItems(AiModelCatalog.cachedModelNames(provider, variables));
    }
  }

  private void load() {
    AiProvider provider = providerSupplier.get();
    if (provider == null || !provider.hasProviderType()) {
      return;
    }
    String key = AiModelCatalog.cacheKey(provider, variables);
    List<String> cached = AiModelCatalog.cachedModelNames(provider, variables);
    if (!cached.isEmpty()) {
      loadedFor = key;
      setItems(cached);
      return;
    }
    if (key.equals(loadedFor)) {
      return;
    }
    loadedFor = key;
    Display display = combo.getDisplay();
    Thread thread =
        new Thread(
            () -> {
              List<String> names;
              try {
                names = AiModelCatalog.listModelNames(provider, variables);
              } catch (Exception e) {
                LogChannel.UI.logDetailed(
                    "Could not list the models of AI provider '"
                        + provider.getName()
                        + "': "
                        + e.getMessage());
                return;
              }
              if (!display.isDisposed()) {
                display.asyncExec(() -> setItems(names));
              }
            },
            "Hop AI model list");
    thread.setDaemon(true);
    thread.start();
  }

  /**
   * Make the items {@code names}, plus what the field holds when that is not one of them. Items are
   * removed and added one by one: replacing them all clears the text, which fires a modify event
   * and marks the dialog changed.
   */
  private void setItems(List<String> names) {
    if (combo.isDisposed() || names == null || names.isEmpty()) {
      return;
    }
    String text = getText();
    String[] current = getItems();
    for (int i = current.length - 1; i >= 0; i--) {
      if (!names.contains(current[i]) && !current[i].equals(text)) {
        remove(i);
      }
    }
    List<String> present = new ArrayList<>(List.of(getItems()));
    for (String name : names) {
      if (!present.contains(name)) {
        add(name);
        present.add(name);
      }
    }
  }

  private String[] getItems() {
    if (combo instanceof ComboVar comboVar) {
      return comboVar.getItems();
    }
    if (combo instanceof Combo plain) {
      return plain.getItems();
    }
    return new String[0];
  }

  private void remove(int index) {
    if (combo instanceof ComboVar comboVar) {
      comboVar.remove(index);
    } else if (combo instanceof Combo plain) {
      plain.remove(index);
    }
  }

  private void add(String item) {
    if (combo instanceof ComboVar comboVar) {
      comboVar.add(item);
    } else if (combo instanceof Combo plain) {
      plain.add(item);
    }
  }

  private String getText() {
    if (combo instanceof ComboVar comboVar) {
      return Const.NVL(comboVar.getText(), "");
    }
    if (combo instanceof Combo plain) {
      return Const.NVL(plain.getText(), "");
    }
    return "";
  }
}
