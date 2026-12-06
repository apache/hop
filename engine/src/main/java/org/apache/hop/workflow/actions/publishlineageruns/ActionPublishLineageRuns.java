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

package org.apache.hop.workflow.actions.publishlineageruns;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageRunPublisher;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

/**
 * Publishes the runs an execution information location recorded to a lineage sink, for example
 * every night for the runs of that day. See {@link LineageRunPublisher}.
 */
@Action(
    id = "PUBLISH_LINEAGE_RUNS",
    name = "i18n::ActionPublishLineageRuns.Name",
    description = "i18n::ActionPublishLineageRuns.Description",
    image = "org/apache/hop/images/publish-lineage-runs.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Utility",
    keywords = "i18n::ActionPublishLineageRuns.Keywords",
    documentationUrl = "/workflow/actions/publishlineageruns.html")
@GuiPlugin
@Getter
@Setter
public class ActionPublishLineageRuns extends ActionBase implements IAction {
  private static final Class<?> PKG = ActionPublishLineageRuns.class;

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "PublishLineageRuns.Dialog.Options";
  public static final String GROUP_OPTIONS = "i18n::ActionPublishLineageRuns.Group.Options";

  @GuiWidgetElement(
      id = "locationName",
      order = "0100",
      type = GuiElementType.METADATA,
      metadata = ExecutionInfoLocation.class,
      label = "i18n::ActionPublishLineageRuns.Location.Label",
      toolTip = "i18n::ActionPublishLineageRuns.Location.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      group = GROUP_OPTIONS,
      groupType = GuiWidgetGroupType.BOXES)
  @HopMetadataProperty(
      key = "location",
      hopMetadataPropertyType = HopMetadataPropertyType.EXEC_INFO_LOCATION)
  private String locationName;

  @GuiWidgetElement(
      id = "sinkName",
      order = "0200",
      type = GuiElementType.METADATA,
      metadata = LineageSink.class,
      label = "i18n::ActionPublishLineageRuns.Sink.Label",
      toolTip = "i18n::ActionPublishLineageRuns.Sink.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      group = GROUP_OPTIONS,
      groupType = GuiWidgetGroupType.BOXES)
  @HopMetadataProperty(key = "sink", hopMetadataPropertyType = HopMetadataPropertyType.LINEAGE_SINK)
  private String sinkName;

  @GuiWidgetElement(
      id = "period",
      order = "0300",
      type = GuiElementType.COMBO,
      variables = false,
      label = "i18n::ActionPublishLineageRuns.Period.Label",
      toolTip = "i18n::ActionPublishLineageRuns.Period.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      group = GROUP_OPTIONS,
      groupType = GuiWidgetGroupType.BOXES)
  @HopMetadataProperty(key = "period", storeWithCode = true)
  private LastPeriod period;

  @GuiWidgetElement(
      id = "nameFilter",
      order = "0400",
      type = GuiElementType.TEXT,
      label = "i18n::ActionPublishLineageRuns.NameFilter.Label",
      toolTip = "i18n::ActionPublishLineageRuns.NameFilter.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      group = GROUP_OPTIONS,
      groupType = GuiWidgetGroupType.BOXES)
  @HopMetadataProperty(key = "name_filter")
  private String nameFilter;

  public ActionPublishLineageRuns() {
    this("");
  }

  public ActionPublishLineageRuns(String name) {
    super(name, "");
    this.period = LastPeriod.ONE_DAY;
  }

  @Override
  public Result execute(Result previousResult, int nr) {
    Result result = previousResult == null ? new Result() : previousResult;
    result.setResult(false);
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.engine.publish_lineage_runs_period",
            (period == null ? LastPeriod.ONE_DAY : period).name()));
    try {
      LineageRunPublisher.Result published =
          new LineageRunPublisher(this, getMetadataProvider(), getLogChannel())
              .publish(
                  locationName, sinkName, period == null ? LastPeriod.ONE_DAY : period, nameFilter);
      logBasic(LineageRunPublisher.describe(published, "lineage sink '" + resolve(sinkName) + "'"));
      if (published.isSuccess()) {
        result.setResult(true);
      } else {
        result.setNrErrors(1);
      }
    } catch (Exception e) {
      logError(BaseMessages.getString(PKG, "ActionPublishLineageRuns.Error", e.getMessage()), e);
      result.setNrErrors(1);
    }
    return result;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return false;
  }

  @Override
  public ActionPublishLineageRuns clone() {
    return (ActionPublishLineageRuns) super.clone();
  }
}
