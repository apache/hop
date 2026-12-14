/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.ui.core.config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.gui.GuiResource;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.widgets.Composite;

/**
 * OpenTelemetry extra group for the standard pipeline/workflow run-configuration editors.
 *
 * <p>The group is registered through {@link GuiCompositeWidgets#registerExtraGroup}; its fields are
 * the {@code @GuiWidgetElement} widgets of {@link OpenTelemetryRunConfigurationOptions}, built by
 * the {@link GuiCompositeWidgets} machinery (no hand-layout of the OTel rows).
 *
 * <p>Load/save work on the standard {@code configurationVariables} list only: the single persisted
 * source of truth. Unknown/advanced variables, descriptions, unrelated ordering and untouched
 * duplicates are preserved; only an owned key whose widget was edited is canonicalized (its
 * effective last assignment is kept, earlier duplicates of that same key are removed, a missing key
 * is added at the end). Blank/inherit removes the owned override; explicit enabled/disabled choices
 * persist as {@code OTEL_SDK_DISABLED=false/true}.
 */
public class OpenTelemetryRunConfigurationWidgets {

  private static final Class<?> PKG = OpenTelemetryRunConfigurationWidgets.class;

  /** Widget id of every owned key, to know which list entries may be canonicalized. */
  private static final Map<String, String> OWNED_BY_WIDGET = new HashMap<>();

  static {
    OWNED_BY_WIDGET.put(
        OpenTelemetryRunConfigurationOptions.WIDGET_ACTIVATION,
        OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED);
    OWNED_BY_WIDGET.put(
        OpenTelemetryRunConfigurationOptions.WIDGET_SERVICE_NAME,
        OpenTelemetryRunConfigurationOptions.OTEL_SERVICE_NAME);
    OWNED_BY_WIDGET.put(
        OpenTelemetryRunConfigurationOptions.WIDGET_ENDPOINT,
        OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_ENDPOINT);
    OWNED_BY_WIDGET.put(
        OpenTelemetryRunConfigurationOptions.WIDGET_PROTOCOL,
        OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_PROTOCOL);
    OWNED_BY_WIDGET.put(
        OpenTelemetryRunConfigurationOptions.WIDGET_COMPRESSION,
        OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_COMPRESSION);
  }

  private final IVariables variables;
  private final OpenTelemetryRunConfigurationOptions options =
      new OpenTelemetryRunConfigurationOptions();

  /** Inner widget machinery for the OTel group, recreated when the editor rebuilds its widgets. */
  private GuiCompositeWidgets otelWidgets;

  /** Parent composite the OTel group was built on, kept to re-populate the widgets on load(). */
  private Composite otelParent;

  /** Widget ids the user actually modified since the last load(). */
  private final Set<String> modifiedWidgetIds = new HashSet<>();

  private boolean loading;

  public OpenTelemetryRunConfigurationWidgets(
      IVariables variables, IHopMetadataProvider metadataProvider) {
    this.variables = variables;
  }

  /**
   * Registers the OpenTelemetry group on the given {@link GuiCompositeWidgets}. Must be called
   * before {@link GuiCompositeWidgets#createCompositeWidgets} so the extra group is merged with the
   * annotated groups of the engine widgets.
   */
  public void registerOpenTelemetryGroup(
      GuiCompositeWidgets widgets, ModifyListener modifyListener) {
    widgets.registerExtraGroup(
        BaseMessages.getString(PKG, "OpenTelemetryRunConfiguration.Group.Label"),
        OpenTelemetryRunConfigurationOptions.GROUP_ORDER,
        GuiResource.getInstance().getImageVariable(),
        parent -> buildGroup(parent, modifyListener));
  }

  private void buildGroup(Composite parent, ModifyListener modifyListener) {
    this.otelParent = parent;
    otelWidgets = new GuiCompositeWidgets(variables);
    otelWidgets.createCompositeWidgets(
        options, null, parent, OpenTelemetryRunConfigurationOptions.WIDGETS_PARENT_ID, null);
    otelWidgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets,
              org.eclipse.swt.widgets.Control changedWidget,
              String widgetId) {
            if (loading) {
              return;
            }
            // Track which widget the user touched so apply() only canonicalizes edited keys.
            if (widgetId != null) {
              modifiedWidgetIds.add(widgetId);
            }
            modifyListener.modifyText(null);
          }
        });
    // Populate with the current options; load() refreshes again when the run configuration is
    // (re)applied to the editor.
    setProjectionContents();
    modifiedWidgetIds.clear();
  }

  /**
   * Loads the owned {@code OTEL_*} keys from {@code configurationVariables} into the widgets. The
   * last assignment wins; blank or {@code inherit} clears the effective override (shown as the
   * inherit choice).
   */
  public void load(List<DescribedVariable> configurationVariables) {
    String activation = null;
    String serviceName = null;
    String endpoint = null;
    String protocol = null;
    String compression = null;
    if (configurationVariables != null) {
      for (DescribedVariable variable : configurationVariables) {
        if (variable == null || variable.getName() == null) {
          continue;
        }
        String name = variable.getName().trim();
        String value = Const.NVL(variable.getValue(), "");
        if (OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED.equals(name)) {
          activation = effectiveActivation(value);
        } else if (OpenTelemetryRunConfigurationOptions.OTEL_SERVICE_NAME.equals(name)) {
          serviceName = value;
        } else if (OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_ENDPOINT.equals(name)) {
          endpoint = value;
        } else if (OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_PROTOCOL.equals(name)) {
          protocol = effectiveChoice(value, OpenTelemetryRunConfigurationOptions.PROTOCOL_INHERIT);
        } else if (OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_COMPRESSION.equals(
            name)) {
          compression =
              effectiveChoice(value, OpenTelemetryRunConfigurationOptions.COMPRESSION_INHERIT);
        }
      }
    }
    options.setActivation(
        Const.NVL(activation, OpenTelemetryRunConfigurationOptions.ACTIVATION_INHERIT));
    options.setServiceName(Const.NVL(serviceName, ""));
    options.setEndpoint(Const.NVL(endpoint, ""));
    options.setProtocol(Const.NVL(protocol, OpenTelemetryRunConfigurationOptions.PROTOCOL_INHERIT));
    options.setCompression(
        Const.NVL(compression, OpenTelemetryRunConfigurationOptions.COMPRESSION_INHERIT));

    setProjectionContents();
    // Only an explicit re-sync consumes edits. Applying a projection must be repeatable, including
    // when an editor extracts into a second copy of the variable list during Save.
    modifiedWidgetIds.clear();
  }

  private void setProjectionContents() {
    if (otelWidgets != null && otelParent != null && !otelParent.isDisposed()) {
      loading = true;
      try {
        otelWidgets.setWidgetsContents(
            options, otelParent, OpenTelemetryRunConfigurationOptions.WIDGETS_PARENT_ID);
      } finally {
        loading = false;
      }
    }
  }

  /**
   * Applies the widget state back into {@code configurationVariables} (the standard list). For each
   * owned key whose widget was edited: blank/inherit removes the owned entries; otherwise the
   * effective value replaces the last assignment (its description preserved) and earlier duplicates
   * of that key are removed; a key without an entry is added at the end. Untouched owned keys and
   * all unrelated entries keep their order and duplicates. Applying does not consume edits; only
   * {@link #load(List)} resets the projection after both editor views have been synchronized.
   */
  public void apply(List<DescribedVariable> configurationVariables) {
    if (configurationVariables == null) {
      return;
    }

    // Flush form -> model for the OTel widgets; the options bean is only a projection.
    if (otelWidgets != null && otelParent != null && !otelParent.isDisposed()) {
      otelWidgets.getWidgetsContents(
          options, OpenTelemetryRunConfigurationOptions.WIDGETS_PARENT_ID);
    }

    // Effective values to persist per owned key (null = blank/inherit -> remove).
    Map<String, String> effective = effectiveValues();

    // Canonicalized keys: only the ones whose widget was edited since the last load().
    Set<String> canonicalizeKeys = new HashSet<>();
    for (String widgetId : modifiedWidgetIds) {
      String key = OWNED_BY_WIDGET.get(widgetId);
      if (key != null) {
        canonicalizeKeys.add(key);
      }
    }

    // Last assignment index of each canonicalized key, to replace exactly that entry.
    Map<String, Integer> lastIndex = new HashMap<>();
    for (int i = 0; i < configurationVariables.size(); i++) {
      DescribedVariable variable = configurationVariables.get(i);
      if (variable != null
          && variable.getName() != null
          && canonicalizeKeys.contains(variable.getName().trim())) {
        lastIndex.put(variable.getName().trim(), i);
      }
    }

    List<DescribedVariable> result = new ArrayList<>(configurationVariables.size());
    for (int i = 0; i < configurationVariables.size(); i++) {
      DescribedVariable variable = configurationVariables.get(i);
      if (variable == null || variable.getName() == null) {
        result.add(variable);
        continue;
      }
      String name = variable.getName().trim();
      if (!canonicalizeKeys.contains(name)) {
        // Untouched owned key or unrelated entry: keep as-is, duplicates and all.
        result.add(variable);
        continue;
      }
      // Canonicalized key: only the effective last assignment is kept, with its description.
      if (lastIndex.get(name) != null && lastIndex.get(name) == i) {
        String value = effective.get(name);
        if (value != null) {
          result.add(new DescribedVariable(name, value, variable.getDescription()));
        }
        // else: blank/inherit - the owned override is removed.
      }
      // earlier duplicates of the key are dropped.
    }

    // A canonicalized key the user gave a value to but that has no entry in the list is added at
    // the end.
    for (String key : canonicalizeKeys) {
      if (!lastIndex.containsKey(key)) {
        String value = effective.get(key);
        if (value != null) {
          result.add(new DescribedVariable(key, value, null));
        }
      }
    }

    configurationVariables.clear();
    configurationVariables.addAll(result);
  }

  private Map<String, String> effectiveValues() {
    Map<String, String> effective = new HashMap<>();
    String activation = options.getActivation();
    if (OpenTelemetryRunConfigurationOptions.ACTIVATION_ENABLED.equals(activation)) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED, "false");
    } else if (OpenTelemetryRunConfigurationOptions.ACTIVATION_DISABLED.equals(activation)) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED, "true");
    } else if (blankToNull(activation) != null
        && !OpenTelemetryRunConfigurationOptions.ACTIVATION_INHERIT.equals(activation)) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_SDK_DISABLED, activation);
    }
    String serviceName = blankToNull(options.getServiceName());
    if (serviceName != null) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_SERVICE_NAME, serviceName);
    }
    String endpoint = blankToNull(options.getEndpoint());
    if (endpoint != null) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_ENDPOINT, endpoint);
    }
    String protocol = options.getProtocol();
    if (blankToNull(protocol) != null
        && !OpenTelemetryRunConfigurationOptions.PROTOCOL_INHERIT.equals(protocol)) {
      effective.put(OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_PROTOCOL, protocol);
    }
    String compression = options.getCompression();
    if (blankToNull(compression) != null
        && !OpenTelemetryRunConfigurationOptions.COMPRESSION_INHERIT.equals(compression)) {
      effective.put(
          OpenTelemetryRunConfigurationOptions.OTEL_EXPORTER_OTLP_COMPRESSION, compression);
    }
    return effective;
  }

  private String effectiveActivation(String value) {
    if (Utils.isEmpty(value)) {
      return OpenTelemetryRunConfigurationOptions.ACTIVATION_INHERIT;
    }
    if ("true".equalsIgnoreCase(value)) {
      return OpenTelemetryRunConfigurationOptions.ACTIVATION_DISABLED;
    }
    if ("false".equalsIgnoreCase(value)) {
      return OpenTelemetryRunConfigurationOptions.ACTIVATION_ENABLED;
    }
    // Expressions are resolved at execution, not while editing the projection.
    return value;
  }

  private String effectiveChoice(String value, String inheritChoice) {
    return Utils.isEmpty(value) ? inheritChoice : value;
  }

  private String blankToNull(String value) {
    if (value == null) {
      return null;
    }
    return value.trim().isEmpty() ? null : value;
  }
}
