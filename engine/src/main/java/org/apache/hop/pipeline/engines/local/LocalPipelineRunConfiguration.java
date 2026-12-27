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

package org.apache.hop.pipeline.engines.local;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.EmptyPipelineRunConfiguration;

@GuiPlugin(description = "Local pipeline run configuration widgets")
@Getter
@Setter
public class LocalPipelineRunConfiguration extends EmptyPipelineRunConfiguration
    implements IPipelineEngineRunConfiguration,
        org.apache.hop.pipeline.engines.IMeasuringLocalPipelineRunConfiguration {

  public static final String WIDGET_ID_WAIT_TIME = "waitTime";
  public static final String WIDGET_ID_LOCK_FREE_ROWSETS = "lockFreeRowSets";
  public static final String WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS = "mitigateBufferDeadlocks";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY =
      "bufferDeadlockSpillDirectory";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL = "bufferDeadlockEagerSpill";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS = "bufferDeadlockBatchRows";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS = "bufferDeadlockMaxRows";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS = "bufferDeadlockCreditRows";
  public static final String WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT =
      "bufferDeadlockLowWaterPercent";

  static final int DEFAULT_BUFFER_DEADLOCK_BATCH_ROWS = 4096;
  static final int DEFAULT_BUFFER_DEADLOCK_MAX_ROWS = 0;
  static final int DEFAULT_BUFFER_DEADLOCK_CREDIT_ROWS = 0;
  static final int DEFAULT_BUFFER_DEADLOCK_LOW_WATER_PERCENT = 50;

  private static final String GENERAL_GROUP =
      "i18n:org.apache.hop.ui.core.gui:GuiCompositeWidgets.Group.General";
  private static final String GENERAL_GROUP_ORDER = "0";
  private static final String BUFFER_LABEL =
      "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.BufferDeadlock";
  private static final String BUFFER_GROUP = BUFFER_LABEL + "Group.Label";
  private static final String BUFFER_GROUP_ORDER = "20";
  public static final String WIDGET_ID_ENABLE_INLINE_CHAINING = "enableInlineChaining";
  public static final String WIDGET_ID_INLINE_HANDOFF_BATCH_SIZE = "inlineHandoffBatchSize";

  @GuiWidgetElement(
      id = "rowSetSize",
      order = "010",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.RowSetSize.Label")
  @HopMetadataProperty(key = "rowset_size")
  protected String rowSetSize;

  @GuiWidgetElement(
      id = "safeModeEnabled",
      order = "020",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.SafeModeEnabled.Label")
  @HopMetadataProperty(key = "safe_mode")
  protected boolean safeModeEnabled;

  @GuiWidgetElement(
      id = "gatheringMetrics",
      order = "030",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.GatheringMetrics.Label")
  @HopMetadataProperty(key = "gather_metrics")
  protected boolean gatheringMetrics;

  @GuiWidgetElement(
      id = "sortTransformsTopologically",
      order = "040",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.SortTransformsTopologically.Label")
  @HopMetadataProperty(key = "topo_sort")
  protected boolean sortingTransformsTopologically;

  /** Whether the feedback is shown. */
  @GuiWidgetElement(
      id = "feedbackShown",
      order = "050",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.FeedbackShown.Label")
  @HopMetadataProperty(key = "show_feedback")
  protected boolean feedbackShown;

  /** The feedback size. */
  @GuiWidgetElement(
      id = "feedbackSize",
      order = "060",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.FeedbackSize.Label")
  @HopMetadataProperty(key = "feedback_size")
  protected String feedbackSize;

  /** The feedback size. */
  @GuiWidgetElement(
      id = WIDGET_ID_WAIT_TIME,
      order = "070",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.WaitTime.Label")
  @HopMetadataProperty(key = "wait_time")
  protected String waitTime;

  /** The feedback size. */
  @GuiWidgetElement(
      id = "sampleTypeInGui",
      order = "080",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.COMBO,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.SampleTypeInGui.Label",
      comboValuesMethod = "getSampleTypes")
  @HopMetadataProperty(key = "sample_type_in_gui")
  protected String sampleTypeInGui;

  /** The feedback size. */
  @GuiWidgetElement(
      id = "sampleSize",
      order = "090",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.SampleSize.Label")
  @HopMetadataProperty(key = "sample_size")
  protected String sampleSize;

  @GuiWidgetElement(
      id = "transactional",
      order = "100",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.Transactional.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.Transactional.ToolTip")
  @HopMetadataProperty(key = "transactional")
  protected boolean transactional;

  /**
   * When enabled, analyze the pipeline for split–rejoin buffer deadlock risk and log findings
   * during prepare. Enabled by default.
   */
  @GuiWidgetElement(
      id = "detectBufferDeadlocks",
      order = "110",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.DetectBufferDeadlocks.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.DetectBufferDeadlocks.ToolTip")
  @HopMetadataProperty(key = "detect_buffer_deadlocks")
  protected boolean detectBufferDeadlocks;

  /**
   * When enabled, allocate spilling rowsets for hops recommended by the buffer-deadlock analyzer.
   * On by default so at-risk topologies make progress (spill to disk) instead of hanging; detection
   * logging already surfaces when this engages.
   */
  @GuiWidgetElement(
      id = WIDGET_ID_MITIGATE_BUFFER_DEADLOCKS,
      order = "120",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.MitigateBufferDeadlocks.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.MitigateBufferDeadlocks.ToolTip")
  @HopMetadataProperty(key = "mitigate_buffer_deadlocks")
  protected boolean mitigateBufferDeadlocks;

  /** Directory for spilled rowset temp files; empty uses the system temporary directory. */
  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_SPILL_DIRECTORY,
      order = "130",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.FOLDER,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.BufferDeadlockSpillDirectory.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.BufferDeadlockSpillDirectory.ToolTip")
  @HopMetadataProperty(key = "buffer_deadlock_spill_directory")
  protected String bufferDeadlockSpillDirectory;

  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_EAGER_SPILL,
      order = "131",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label = BUFFER_LABEL + "Eager.Label",
      toolTip = BUFFER_LABEL + "Eager.ToolTip")
  @HopMetadataProperty(key = "buffer_deadlock_eager_spill")
  private boolean bufferDeadlockEagerSpill;

  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_BATCH_ROWS,
      order = "132",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label = BUFFER_LABEL + "Batch.Label",
      toolTip = BUFFER_LABEL + "Batch.ToolTip")
  @HopMetadataProperty(
      key = "buffer_deadlock_batch_rows",
      jsonNonIntegerKey = "buffer_deadlock_batch_rows_expression")
  private String bufferDeadlockBatchRows = Integer.toString(DEFAULT_BUFFER_DEADLOCK_BATCH_ROWS);

  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_MAX_ROWS,
      order = "133",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label = BUFFER_LABEL + "Max.Label",
      toolTip = BUFFER_LABEL + "Max.ToolTip")
  @HopMetadataProperty(
      key = "buffer_deadlock_max_rows",
      jsonNonIntegerKey = "buffer_deadlock_max_rows_expression")
  private String bufferDeadlockMaxRows = Integer.toString(DEFAULT_BUFFER_DEADLOCK_MAX_ROWS);

  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_CREDIT_ROWS,
      order = "134",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label = BUFFER_LABEL + "Credit.Label",
      toolTip = BUFFER_LABEL + "Credit.ToolTip")
  @HopMetadataProperty(
      key = "buffer_deadlock_credit_rows",
      jsonNonIntegerKey = "buffer_deadlock_credit_rows_expression")
  private String bufferDeadlockCreditRows = Integer.toString(DEFAULT_BUFFER_DEADLOCK_CREDIT_ROWS);

  @GuiWidgetElement(
      id = WIDGET_ID_BUFFER_DEADLOCK_LOW_WATER_PERCENT,
      order = "135",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = BUFFER_GROUP,
      groupOrder = BUFFER_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label = BUFFER_LABEL + "Low.Label",
      toolTip = BUFFER_LABEL + "Low.ToolTip")
  @HopMetadataProperty(
      key = "buffer_deadlock_low_water_percent",
      jsonNonIntegerKey = "buffer_deadlock_low_water_percent_expression")
  private String bufferDeadlockLowWaterPercent =
      Integer.toString(DEFAULT_BUFFER_DEADLOCK_LOW_WATER_PERCENT);

  /**
   * Experimental: lock-free row sets between transforms. The wait time for buffer checks is not
   * used then.
   */
  @GuiWidgetElement(
      id = WIDGET_ID_LOCK_FREE_ROWSETS,
      order = "140",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.LockFreeRowSets.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.LockFreeRowSets.ToolTip")
  @HopMetadataProperty(key = "lock_free_rowsets")
  protected boolean lockFreeRowSets;

  @GuiWidgetElement(
      id = WIDGET_ID_ENABLE_INLINE_CHAINING,
      order = "150",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.CHECKBOX,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.EnableInlineChaining.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.EnableInlineChaining.ToolTip")
  @HopMetadataProperty(key = "enable_inline_chaining")
  private boolean enableInlineChaining;

  @GuiWidgetElement(
      id = WIDGET_ID_INLINE_HANDOFF_BATCH_SIZE,
      order = "151",
      parentId = PipelineRunConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GENERAL_GROUP,
      groupOrder = GENERAL_GROUP_ORDER,
      type = GuiElementType.TEXT,
      label =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.InlineHandoffBatchSize.Label",
      toolTip =
          "i18n:org.apache.hop.ui.pipeline.config:PipelineRunConfigurationDialog.InlineHandoffBatchSize.ToolTip")
  @HopMetadataProperty(key = "inline_handoff_batch_size")
  private int inlineHandoffBatchSize = 256;

  @SuppressWarnings("java:S115")
  public enum SampleType {
    None,
    First,
    Last,
    Random;
  }

  public LocalPipelineRunConfiguration() {
    super();
    // The engine it configures: needed to save it, also when it isn't created from metadata
    setEnginePluginId("Local");
    setEnginePluginName("Hop local pipeline engine");
    this.rowSetSize = Integer.toString(Const.ROWS_IN_ROWSET);
    this.feedbackShown = false;
    this.feedbackSize = Integer.toString(Const.ROWS_UPDATE);
    this.waitTime = EnvUtil.getSystemProperty(Const.HOP_DEFAULT_BUFFER_POLLING_WAITTIME, "20");
    this.sampleTypeInGui = SampleType.Last.name();
    this.sampleSize = "100";
    this.transactional = false;
    this.detectBufferDeadlocks = true;
    this.mitigateBufferDeadlocks = true;
    this.bufferDeadlockSpillDirectory = "";
    this.lockFreeRowSets = false;
  }

  public LocalPipelineRunConfiguration(LocalPipelineRunConfiguration config) {
    super(config);
    this.rowSetSize = config.rowSetSize;
    this.feedbackShown = config.feedbackShown;
    this.feedbackSize = config.feedbackSize;
    this.waitTime = config.waitTime;
    this.safeModeEnabled = config.safeModeEnabled;
    this.gatheringMetrics = config.gatheringMetrics;
    this.sortingTransformsTopologically = config.sortingTransformsTopologically;
    this.sampleTypeInGui = config.sampleTypeInGui;
    this.sampleSize = config.sampleSize;
    this.transactional = config.transactional;
    this.detectBufferDeadlocks = config.detectBufferDeadlocks;
    this.mitigateBufferDeadlocks = config.mitigateBufferDeadlocks;
    this.bufferDeadlockSpillDirectory = config.bufferDeadlockSpillDirectory;
    this.bufferDeadlockEagerSpill = config.bufferDeadlockEagerSpill;
    this.bufferDeadlockBatchRows = config.bufferDeadlockBatchRows;
    this.bufferDeadlockMaxRows = config.bufferDeadlockMaxRows;
    this.bufferDeadlockCreditRows = config.bufferDeadlockCreditRows;
    this.bufferDeadlockLowWaterPercent = config.bufferDeadlockLowWaterPercent;
    this.lockFreeRowSets = config.lockFreeRowSets;
    this.enableInlineChaining = config.enableInlineChaining;
    this.inlineHandoffBatchSize = config.inlineHandoffBatchSize;
  }

  @Override
  public String getGuiWidgetsListenerClassName() {
    return "org.apache.hop.ui.pipeline.config.LocalPipelineRunConfigurationWidgetsListener";
  }

  @Override
  public LocalPipelineRunConfiguration clone() {
    return new LocalPipelineRunConfiguration(this);
  }

  public List<String> getSampleTypes(ILogChannel log, IHopMetadataProvider metadataProvider) {
    List<String> list = new ArrayList<>();
    for (SampleType type : SampleType.values()) {
      list.add(type.name());
    }
    return list;
  }
}
