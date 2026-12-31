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

package org.apache.hop.pipeline.edit;

import java.util.List;
import java.util.Map;

/**
 * One change to a pipeline, as {@link PipelineEditor} checks and applies it. Transforms are named
 * by their name in the pipeline; properties by their {@code HopMetadataProperty} key, dotted for a
 * nested one ({@code file.name}). The properties of a transform are those of its plugin, and the
 * settings every transform has: see {@link PipelineEditor#transformSettings()}.
 */
public sealed interface PipelineEdit {

  /**
   * Add a transform.
   *
   * @param name the name of the new transform
   * @param pluginId the transform plugin, such as {@code Dummy}
   * @param x where to put it on the canvas
   * @param y where to put it on the canvas
   * @param transformXml optional: a {@code <transform>} element of the same plugin to take the
   *     settings from; the plugin id falls back on its {@code <type>}
   * @param properties optional: properties to set after that
   */
  record AddTransform(
      String name,
      String pluginId,
      int x,
      int y,
      String transformXml,
      Map<String, String> properties)
      implements PipelineEdit {}

  /** Delete a transform and every hop to or from it. */
  record DeleteTransform(String name) implements PipelineEdit {}

  /** Rename a transform. Hops follow it. */
  record RenameTransform(String name, String newName) implements PipelineEdit {}

  /** Set properties of a transform. */
  record ConfigureTransform(String name, Map<String, String> properties) implements PipelineEdit {}

  /**
   * Replace the settings of a transform with those of a {@code <transform>} element of the same
   * plugin. Its name, its place on the canvas and its error handling stay.
   */
  record ReplaceTransform(String name, String transformXml) implements PipelineEdit {}

  /** Move a transform on the canvas. */
  record SetTransformLocation(String name, int x, int y) implements PipelineEdit {}

  /**
   * Arrange transforms on the canvas along their hops, from left to right and without overlaps, as
   * <i>Arrange transforms</i> of Hop GUI does. A note moves with the transform next to it.
   *
   * @param names the transforms to arrange, as a block where they are now; empty for all of them
   */
  record ArrangeTransforms(List<String> names) implements PipelineEdit {}

  /** Add a hop. */
  record AddHop(String from, String to, boolean enabled) implements PipelineEdit {}

  /**
   * Delete the hop from one transform to another, with the error handling that sends rows over it.
   */
  record DeleteHop(String from, String to) implements PipelineEdit {}

  /**
   * Change the hop from one transform to another.
   *
   * @param enabled whether the hop is enabled; null leaves it as it is
   */
  record ChangeHop(String from, String to, Boolean enabled) implements PipelineEdit {}

  /**
   * Send the rows a transform fails on to another transform, instead of stopping the pipeline. The
   * hop to it is added when it isn't there, and enabled. A transform has one such hop: the one to
   * another transform is deleted.
   *
   * @param target the transform the rows go to
   * @param properties optional: settings by the key they have in the file, such as {@code
   *     max_errors}: see {@link PipelineEditor#errorHandlingSettings()}
   */
  record SetErrorHandling(String name, String target, Map<String, String> properties)
      implements PipelineEdit {}

  /**
   * Set properties of the pipeline itself, such as its description: see {@link
   * PipelineEditor#pipelineSettings()}.
   */
  record ConfigurePipeline(Map<String, String> properties) implements PipelineEdit {}

  /**
   * Set a parameter of the pipeline, which is added when it isn't there.
   *
   * @param defaultValue its default value; null leaves it as it is
   * @param description what it is for; null leaves it as it is
   */
  record SetParameter(String name, String defaultValue, String description)
      implements PipelineEdit {}

  /** Delete a parameter of the pipeline. */
  record DeleteParameter(String name) implements PipelineEdit {}

  /**
   * Add a note to the canvas.
   *
   * @param width the width, or null for the default
   * @param height the height, or null for the default
   */
  record AddNote(String text, int x, int y, Integer width, Integer height)
      implements PipelineEdit {}
}
