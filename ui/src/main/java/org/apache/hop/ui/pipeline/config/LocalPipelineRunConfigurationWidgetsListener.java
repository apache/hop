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

import java.util.Set;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Control;

/** Updates local engine options that depend on other settings in the form. */
public class LocalPipelineRunConfigurationWidgetsListener extends GuiCompositeWidgetsAdapter {

  private final IPipelineEngineRunConfiguration runConfiguration;

  public LocalPipelineRunConfigurationWidgetsListener(
      IPipelineEngineRunConfiguration runConfiguration) {
    this.runConfiguration = runConfiguration;
  }

  @Override
  public void widgetsPopulated(final GuiCompositeWidgets compositeWidgets) {
    enableWaitTime(compositeWidgets);
    enableSpillSettings(compositeWidgets);
    updateBatchSizeVisibility(compositeWidgets);
  }

  @Override
  public void widgetModified(
      final GuiCompositeWidgets compositeWidgets,
      final Control changedWidget,
      final String widgetId) {
    if (WIDGET_ID_LOCK_FREE_ROWSETS.equals(widgetId)) {
      enableWaitTime(compositeWidgets);
    } else if (WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS.equals(widgetId)
        || WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL.equals(widgetId)) {
      enableSpillSettings(compositeWidgets);
    } else if (LocalPipelineRunConfiguration.WIDGET_ID_ENABLE_INLINE_CHAINING.equals(widgetId)) {
      updateBatchSizeVisibility(compositeWidgets);
    }
  }

  private void updateBatchSizeVisibility(final GuiCompositeWidgets compositeWidgets) {
    final var checkbox =
        compositeWidgets
            .getWidgetsMap()
            .get(LocalPipelineRunConfiguration.WIDGET_ID_ENABLE_INLINE_CHAINING);
    if (checkbox instanceof Button button && !button.isDisposed()) {
      compositeWidgets.setWidgetsHidden(
          runConfiguration,
          button.getSelection()
              ? Set.of()
              : Set.of(LocalPipelineRunConfiguration.WIDGET_ID_INLINE_HANDOFF_BATCH_SIZE));
    }
  }

  private static void enableWaitTime(final GuiCompositeWidgets compositeWidgets) {
    final var lockFree = compositeWidgets.getWidgetsMap().get(WIDGET_ID_LOCK_FREE_ROWSETS);
    if (lockFree instanceof Button button && !button.isDisposed()) {
      setWidgetEnabled(compositeWidgets, WIDGET_ID_WAIT_TIME, !button.getSelection());
    }
  }

  private static void enableSpillSettings(final GuiCompositeWidgets compositeWidgets) {
    final var mitigate = compositeWidgets.getWidgetsMap().get(WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS);
    if (!(mitigate instanceof Button button) || button.isDisposed()) {
      return;
    }
    final boolean enabled = button.getSelection();
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY, enabled);
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL, enabled);

    final var eager = compositeWidgets.getWidgetsMap().get(WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL);
    final boolean adaptive =
        enabled && !(eager instanceof Button spill && !spill.isDisposed() && spill.getSelection());
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS, adaptive);
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS, adaptive);
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS, adaptive);
    setWidgetEnabled(compositeWidgets, WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT, adaptive);
  }

  private static void setWidgetEnabled(
      final GuiCompositeWidgets compositeWidgets, final String widgetId, final boolean enabled) {
    setEnabled(compositeWidgets.getWidgetsMap().get(widgetId), enabled);
    setEnabled(compositeWidgets.getLabelsMap().get(widgetId), enabled);
    setEnabled(compositeWidgets.getActionWidgetsMap().get(widgetId), enabled);
  }

  private static void setEnabled(final Control control, final boolean enabled) {
    if (control != null && !control.isDisposed()) {
      control.setEnabled(enabled);
    }
  }
}
