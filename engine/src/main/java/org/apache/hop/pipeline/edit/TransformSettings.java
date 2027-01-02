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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.edit.MetadataPropertyKeys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PartitionerPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.IPartitioner;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;

/**
 * The settings every transform has next to those of its plugin: its description, how many copies of
 * it run, how it hands out rows and how it is partitioned. They are set by the key they have in the
 * {@code <transform>} element, where they stand between the properties of the plugin.
 */
final class TransformSettings {
  private static final Class<?> PKG = PipelineEditor.class;

  static final String DESCRIPTION = "description";
  static final String COPIES = "copies";
  static final String DISTRIBUTE = "distribute";
  static final String PARTITIONING = "partitioning.";
  static final String PARTITIONING_METHOD = PARTITIONING + "method";
  static final String PARTITIONING_SCHEMA = PARTITIONING + "schema_name";

  private TransformSettings() {}

  /** The settings, as the properties of a plugin are listed. */
  static List<Settable> keys() {
    List<Settable> keys = new ArrayList<>();
    keys.add(setting(DESCRIPTION, String.class, null, null, HopMetadataPropertyType.NONE));
    keys.add(setting(COPIES, String.class, null, "1", HopMetadataPropertyType.NONE));
    keys.add(setting(DISTRIBUTE, boolean.class, null, true, HopMetadataPropertyType.NONE));
    keys.add(
        setting(
            PARTITIONING_METHOD,
            String.class,
            methods(),
            TransformPartitioningMeta.methodCodes[0],
            HopMetadataPropertyType.NONE));
    keys.add(
        setting(
            PARTITIONING_SCHEMA,
            String.class,
            null,
            null,
            HopMetadataPropertyType.PARTITION_SCHEMA));
    for (IPlugin plugin : partitioners()) {
      for (Settable key : partitionerKeys(plugin)) {
        String of = message("PipelineEditor.Setting.OfPartitioner", plugin.getIds()[0]);
        keys.add(
            new Settable(
                PARTITIONING + key.key(),
                key.type(),
                key.password(),
                key.values(),
                key.items(),
                key.keys(),
                key.description() == null ? of : of + ". " + key.description(),
                key.defaultValue(),
                key.propertyType()));
      }
    }
    return keys;
  }

  private static Settable setting(
      String key,
      Class<?> type,
      List<String> values,
      Object defaultValue,
      HopMetadataPropertyType propertyType) {
    return new Settable(
        key,
        type,
        false,
        values,
        null,
        null,
        message("PipelineEditor.Setting." + key),
        defaultValue,
        propertyType);
  }

  /**
   * Set these settings on a transform.
   *
   * @param provider has the partition schemas
   * @return the keys that are no such setting
   * @throws HopException when a setting doesn't take its value
   */
  static List<String> set(
      TransformMeta transform, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> notSet = new ArrayList<>();
    Map<String, String> ofPartitioner = new LinkedHashMap<>();
    String method = null;
    String schema = null;
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      String key = entry.getKey().trim();
      String value = entry.getValue();
      switch (key.toLowerCase(Locale.ROOT)) {
        case DESCRIPTION -> transform.setDescription(value);
        case COPIES -> transform.setCopiesString(copies(transform, value.trim()));
        case DISTRIBUTE -> {
          transform.setDistributes(bool(key, value));
          transform.setRowDistribution(null);
        }
        case PARTITIONING_METHOD -> method = method(value.trim());
        case PARTITIONING_SCHEMA -> schema = value.trim();
        default -> {
          if (StringUtils.startsWithIgnoreCase(key, PARTITIONING)) {
            ofPartitioner.put(key.substring(PARTITIONING.length()), value);
          } else {
            notSet.add(entry.getKey());
          }
        }
      }
    }
    if (method != null || schema != null || !ofPartitioner.isEmpty()) {
      setPartitioning(transform, method, schema, ofPartitioner, provider);
    }
    return notSet;
  }

  private static void setPartitioning(
      TransformMeta transform,
      String method,
      String schema,
      Map<String, String> ofPartitioner,
      IHopMetadataProvider provider)
      throws HopException {
    TransformPartitioningMeta partitioning = transform.getTransformPartitioningMeta();
    if (partitioning == null) {
      partitioning = new TransformPartitioningMeta();
      transform.setTransformPartitioningMeta(partitioning);
    }
    if (method != null) {
      partitioning.setMethod(method);
    }
    if (schema != null) {
      partitioning.setPartitionSchema(schema(schema, provider));
    }
    if (ofPartitioner.isEmpty()) {
      return;
    }
    IPartitioner partitioner = partitioning.getPartitioner();
    List<String> notSet =
        partitioner == null
            ? List.copyOf(ofPartitioner.keySet())
            : MetadataPropertySetter.set(partitioner, ofPartitioner, provider);
    if (!notSet.isEmpty()) {
      throw new HopException(
          message(
              "PipelineEditor.NotOfPartitioner",
              PARTITIONING + String.join(", " + PARTITIONING, notSet),
              partitioning.getMethod()));
    }
  }

  /**
   * Refuse to partition a transform without a partition schema: Hop would make up its partitions.
   *
   * @param transform a transform of a pipeline, which can have a schema already
   * @param keys the settings that were set
   */
  static void requirePartitionSchema(TransformMeta transform, List<String> keys)
      throws HopException {
    TransformPartitioningMeta partitioning = transform.getTransformPartitioningMeta();
    if (keys.stream().anyMatch(key -> PARTITIONING_METHOD.equalsIgnoreCase(key.trim()))
        && partitioning.isPartitioned()
        && (partitioning.getPartitionSchema() == null
            || Utils.isEmpty(partitioning.getPartitionSchema().getName()))) {
      throw new HopException(
          message("PipelineEditor.PartitionSchemaRequired", partitioning.getMethod()));
    }
  }

  /**
   * A transform to try settings on, in place of one of a pipeline: when the settings of a
   * partitioning plugin come without the method, the transform has that already.
   */
  static void prepareForCheck(TransformMeta transform, Map<String, String> properties)
      throws HopException {
    List<String> ofPartitioner = new ArrayList<>();
    for (String key : properties.keySet()) {
      String trimmed = key == null ? "" : key.trim();
      if (PARTITIONING_METHOD.equalsIgnoreCase(trimmed)) {
        return;
      }
      if (StringUtils.startsWithIgnoreCase(trimmed, PARTITIONING)
          && !PARTITIONING_SCHEMA.equalsIgnoreCase(trimmed)) {
        ofPartitioner.add(trimmed.substring(PARTITIONING.length()));
      }
    }
    if (ofPartitioner.isEmpty()) {
      return;
    }
    for (IPlugin plugin : partitioners()) {
      List<String> keys = partitionerKeys(plugin).stream().map(Settable::key).toList();
      if (ofPartitioner.stream().allMatch(key -> keys.stream().anyMatch(key::equalsIgnoreCase))) {
        transform.setTransformPartitioningMeta(new TransformPartitioningMeta());
        transform.getTransformPartitioningMeta().setMethod(plugin.getIds()[0]);
        return;
      }
    }
  }

  /** Whether a value comes from a variable, so that only the run tells what it is. */
  static boolean isVariable(String value) {
    return value.contains("${") || value.contains("%%");
  }

  /** A whole number from 1, or a variable that gives one. */
  private static String copies(TransformMeta transform, String value) throws HopException {
    if (!isVariable(value) && !value.matches("[1-9][0-9]{0,5}")) {
      throw new HopException(message("PipelineEditor.BadCopies", value));
    }
    if (!"1".equals(value) && !transform.supportsMultiCopyExecution()) {
      throw new HopException(message("PipelineEditor.OneCopyOnly", transform.getName()));
    }
    return value;
  }

  private static boolean bool(String key, String value) throws HopException {
    return switch (value.trim().toLowerCase(Locale.ROOT)) {
      case "true", "y", "yes", "1" -> true;
      case "false", "n", "no", "0" -> false;
      default -> throw new HopException(message("PipelineEditor.BadBoolean", key, value));
    };
  }

  /** The code of a partitioning method, as the file holds it: another one would mean none. */
  private static String method(String value) throws HopException {
    for (String method : methods()) {
      if (method.equalsIgnoreCase(value)) {
        return method;
      }
    }
    throw new HopException(
        message("PipelineEditor.UnknownPartitioner", value, String.join(", ", methods())));
  }

  private static List<String> methods() {
    List<String> methods = new ArrayList<>(List.of(TransformPartitioningMeta.methodCodes));
    for (IPlugin plugin : partitioners()) {
      methods.add(plugin.getIds()[0]);
    }
    return methods;
  }

  private static List<IPlugin> partitioners() {
    List<IPlugin> plugins =
        new ArrayList<>(PluginRegistry.getInstance().getPlugins(PartitionerPluginType.class));
    plugins.sort((a, b) -> a.getIds()[0].compareToIgnoreCase(b.getIds()[0]));
    return plugins;
  }

  private static List<Settable> partitionerKeys(IPlugin plugin) {
    try {
      return MetadataPropertyKeys.of(PluginRegistry.getInstance().loadClass(plugin)).settable();
    } catch (HopException e) {
      // One that can't be loaded can't be used either
      return List.of();
    }
  }

  private static PartitionSchema schema(String name, IHopMetadataProvider provider)
      throws HopException {
    PartitionSchema schema =
        provider == null ? null : provider.getSerializer(PartitionSchema.class).load(name);
    if (schema == null) {
      throw new HopException(message("PipelineEditor.PartitionSchemaNotFound", name));
    }
    return schema;
  }

  private static String message(String key, Object... parameters) {
    return BaseMessages.getString(PKG, key, parameters);
  }
}
