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

package org.apache.hop.workflow.edit;

import java.util.List;
import java.util.Map;

/**
 * One change to a workflow, as {@link WorkflowEditor} checks and applies it. Actions are named by
 * their name in the workflow; properties by their {@code HopMetadataProperty} key, dotted for a
 * nested one. The properties of an action are those of its plugin, and the settings every action
 * has: see {@link WorkflowEditor#actionSettings()}.
 */
public sealed interface WorkflowEdit {

  /**
   * Add an action.
   *
   * @param name the name of the new action
   * @param pluginId the action plugin, such as {@code SPECIAL} for Start
   * @param x where to put it on the canvas
   * @param y where to put it on the canvas
   * @param actionXml optional: an {@code <action>} element of the same plugin to take the settings
   *     from
   * @param properties optional: properties to set after that
   */
  record AddAction(
      String name, String pluginId, int x, int y, String actionXml, Map<String, String> properties)
      implements WorkflowEdit {

    /** Add an action of the plugin with its defaults, and properties to set on it. */
    public AddAction(String name, String pluginId, int x, int y, Map<String, String> properties) {
      this(name, pluginId, x, y, null, properties);
    }
  }

  /** Delete an action and every hop to or from it. */
  record DeleteAction(String name) implements WorkflowEdit {}

  /** Rename an action. Hops follow it. */
  record RenameAction(String name, String newName) implements WorkflowEdit {}

  /** Set properties of an action. */
  record ConfigureAction(String name, Map<String, String> properties) implements WorkflowEdit {}

  /**
   * Replace the settings of an action with those of an {@code <action>} element of the same plugin.
   * Its name and place on the canvas stay.
   */
  record ReplaceAction(String name, String actionXml) implements WorkflowEdit {}

  /** Move an action on the canvas. */
  record SetActionLocation(String name, int x, int y) implements WorkflowEdit {}

  /**
   * Arrange actions on the canvas along their hops, from left to right and without overlaps, as
   * <i>Arrange actions</i> of Hop GUI does. A note moves with the action next to it.
   *
   * @param names the actions to arrange, as a block where they are now; empty for all of them
   */
  record ArrangeActions(List<String> names) implements WorkflowEdit {}

  /**
   * Add a hop.
   *
   * @param evaluation followed when the action succeeds (true) or fails (false); not used when the
   *     hop is unconditional
   * @param unconditional followed whatever the result of the action
   */
  record AddHop(String from, String to, boolean enabled, boolean evaluation, boolean unconditional)
      implements WorkflowEdit {}

  /** Delete the hop from one action to another. */
  record DeleteHop(String from, String to) implements WorkflowEdit {}

  /**
   * Change the hop from one action to another. A null value leaves that setting as it is.
   *
   * @param evaluation followed when the action succeeds (true) or fails (false)
   * @param unconditional followed whatever the result of the action
   */
  record ChangeHop(
      String from, String to, Boolean enabled, Boolean evaluation, Boolean unconditional)
      implements WorkflowEdit {}

  /**
   * Set properties of the workflow itself, such as its description: see {@link
   * WorkflowEditor#workflowSettings()}.
   */
  record ConfigureWorkflow(Map<String, String> properties) implements WorkflowEdit {}

  /**
   * Set a parameter of the workflow, which is added when it isn't there.
   *
   * @param defaultValue its default value; null leaves it as it is
   * @param description what it is for; null leaves it as it is
   */
  record SetParameter(String name, String defaultValue, String description)
      implements WorkflowEdit {}

  /** Delete a parameter of the workflow. */
  record DeleteParameter(String name) implements WorkflowEdit {}

  /**
   * Add a note to the canvas.
   *
   * @param width the width, or null for the default
   * @param height the height, or null for the default
   */
  record AddNote(String text, int x, int y, Integer width, Integer height)
      implements WorkflowEdit {}
}
