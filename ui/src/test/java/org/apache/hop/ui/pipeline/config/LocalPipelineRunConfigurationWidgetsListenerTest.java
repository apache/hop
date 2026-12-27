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

package org.apache.hop.ui.pipeline.config;

import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_LOCK_FREE_ROWSETS;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS;
import static org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.WIDGET_ID_WAIT_TIME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.gui.plugin.GuiElements;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.gui.plugin.GuiWidgetGroups;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.ui.core.config.OpenTelemetryRunConfigurationOptions;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.IGuiPluginCompositeWidgetsListener;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Control;
import org.junit.jupiter.api.Test;

class LocalPipelineRunConfigurationWidgetsListenerTest {

  private static final List<String> ADAPTIVE_WIDGETS =
      List.of(
          WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS,
          WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS,
          WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS,
          WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT);

  @Test
  void theEditorCanBuildTheListenerTheLocalEngineNames() throws Exception {
    final var configuration = new LocalPipelineRunConfiguration();
    final var className = configuration.getGuiWidgetsListenerClassName();
    assertNotNull(className);

    final var listener =
        configuration
            .getClass()
            .getClassLoader()
            .loadClass(className)
            .getConstructor(IPipelineEngineRunConfiguration.class)
            .newInstance(configuration);
    assertTrue(listener instanceof IGuiPluginCompositeWidgetsListener);
  }

  @Test
  void bufferDeadlockSettingsShareATabBetweenGeneralAndOpenTelemetry() {
    final var elements =
        Arrays.stream(LocalPipelineRunConfiguration.class.getDeclaredFields())
            .filter(field -> field.isAnnotationPresent(GuiWidgetElement.class))
            .map(field -> new GuiElements(field.getAnnotation(GuiWidgetElement.class), field))
            .toList();
    assertEquals(GuiWidgetGroupType.TABS, GuiWidgetGroups.typeOf(elements));

    final var groups = GuiWidgetGroups.from(elements, "General");
    assertEquals(2, groups.size());
    assertTrue(groups.get(0).getElements().stream().anyMatch(e -> e.getId().equals("rowSetSize")));
    final var bufferTab = groups.get(1);
    assertTrue(
        bufferTab.getOrder().compareTo(OpenTelemetryRunConfigurationOptions.GROUP_ORDER) < 0);
    assertEquals(
        List.of(
            "detectBufferDeadlocks",
            WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS,
            WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY,
            WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL,
            WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS,
            WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS,
            WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS,
            WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT),
        bufferTab.getElements().stream().map(GuiElements::getId).toList());
  }

  @Test
  void updatesDependentControlsOnPopulationAndWhenPolicyChanges() {
    final var listener =
        new LocalPipelineRunConfigurationWidgetsListener(new LocalPipelineRunConfiguration());
    final var composite = mock(GuiCompositeWidgets.class);
    final var mitigate = mock(Button.class);
    final var eager = trackEnabled(mock(Button.class));
    final var lockFree = mock(Button.class);
    final var browse = trackEnabled(mock(Button.class));
    final Map<String, Control> widgets = new HashMap<>();
    final Map<String, Control> labels = new HashMap<>();
    widgets.put(WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS, mitigate);
    widgets.put(WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL, eager);
    widgets.put(WIDGET_ID_LOCK_FREE_ROWSETS, lockFree);
    for (final var id : ADAPTIVE_WIDGETS) {
      widgets.put(id, trackEnabled(mock(Control.class)));
      labels.put(id, trackEnabled(mock(Control.class)));
    }
    for (final var id : List.of(WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY, WIDGET_ID_WAIT_TIME)) {
      widgets.put(id, trackEnabled(mock(Control.class)));
      labels.put(id, trackEnabled(mock(Control.class)));
    }
    when(composite.getWidgetsMap()).thenReturn(widgets);
    when(composite.getLabelsMap()).thenReturn(labels);
    when(composite.getActionWidgetsMap())
        .thenReturn(Map.of(WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY, browse));

    listener.widgetsPopulated(composite);
    assertSpillControls(widgets, labels, browse, false, false);
    assertTrue(widgets.get(WIDGET_ID_WAIT_TIME).getEnabled());
    assertTrue(labels.get(WIDGET_ID_WAIT_TIME).getEnabled());

    when(mitigate.getSelection()).thenReturn(true);
    listener.widgetModified(composite, mitigate, WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS);
    assertSpillControls(widgets, labels, browse, true, true);

    when(eager.getSelection()).thenReturn(true);
    listener.widgetModified(composite, eager, WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL);
    assertSpillControls(widgets, labels, browse, true, false);

    when(eager.getSelection()).thenReturn(false);
    listener.widgetModified(composite, eager, WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL);
    assertSpillControls(widgets, labels, browse, true, true);

    when(lockFree.getSelection()).thenReturn(true);
    listener.widgetModified(composite, lockFree, WIDGET_ID_LOCK_FREE_ROWSETS);
    assertFalse(widgets.get(WIDGET_ID_WAIT_TIME).getEnabled());
    assertFalse(labels.get(WIDGET_ID_WAIT_TIME).getEnabled());
    assertSpillControls(widgets, labels, browse, true, true);
  }

  private static <T extends Control> T trackEnabled(final T control) {
    final var enabled = new AtomicBoolean(true);
    when(control.getEnabled()).thenAnswer(invocation -> enabled.get());
    doAnswer(
            invocation -> {
              enabled.set(invocation.getArgument(0));
              return null;
            })
        .when(control)
        .setEnabled(anyBoolean());
    return control;
  }

  private static void assertSpillControls(
      final Map<String, Control> widgets,
      final Map<String, Control> labels,
      final Button browse,
      final boolean spillEnabled,
      final boolean adaptiveEnabled) {
    assertEquals(spillEnabled, widgets.get(WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL).getEnabled());
    assertEquals(spillEnabled, widgets.get(WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY).getEnabled());
    assertEquals(spillEnabled, labels.get(WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY).getEnabled());
    assertEquals(spillEnabled, browse.getEnabled());
    for (final var id : ADAPTIVE_WIDGETS) {
      assertEquals(adaptiveEnabled, widgets.get(id).getEnabled(), id);
      assertEquals(adaptiveEnabled, labels.get(id).getEnabled(), id);
    }
  }

  @Test
  void batchSizeVisibilityFollowsInlineChainingCheckbox() {
    final var configuration = new LocalPipelineRunConfiguration();
    final var listener = new LocalPipelineRunConfigurationWidgetsListener(configuration);
    final var widgets = mock(GuiCompositeWidgets.class);
    final var checkbox = mock(Button.class);
    final var checkboxId = LocalPipelineRunConfiguration.WIDGET_ID_ENABLE_INLINE_CHAINING;
    final var hidden = Set.of(LocalPipelineRunConfiguration.WIDGET_ID_INLINE_HANDOFF_BATCH_SIZE);
    when(widgets.getWidgetsMap()).thenReturn(Map.of(checkboxId, checkbox));
    when(checkbox.getSelection()).thenReturn(false, true, false);

    listener.widgetsPopulated(widgets);
    listener.widgetModified(widgets, checkbox, checkboxId);
    listener.widgetModified(widgets, checkbox, checkboxId);

    final var order = inOrder(widgets);
    order.verify(widgets).setWidgetsHidden(configuration, hidden);
    order.verify(widgets).setWidgetsHidden(configuration, Set.of());
    order.verify(widgets).setWidgetsHidden(configuration, hidden);
  }
}
