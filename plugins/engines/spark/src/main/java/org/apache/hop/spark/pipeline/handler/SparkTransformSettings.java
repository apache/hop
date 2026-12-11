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

package org.apache.hop.spark.pipeline.handler;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import lombok.Getter;
import org.apache.hop.pipeline.transform.ITransformMeta;

/**
 * What a native handler does with each setting of its transform, by the setting's path of field
 * names in the metadata class ({@code outputFields.trimType} for a setting of the elements of a
 * list). A test compares this with the settings of the metadata class, so a setting added to the
 * transform fails the build until the handler takes it into account.
 */
public final class SparkTransformSettings {

  @Getter private final Class<? extends ITransformMeta> metaClass;
  private final Set<String> read = new TreeSet<>();
  private final Set<String> declined = new TreeSet<>();
  private final Set<String> outputFields = new TreeSet<>();
  private final Set<String> byHop = new TreeSet<>();
  private final Set<String> noEffect = new TreeSet<>();
  @Getter private final Map<String, String> differences = new TreeMap<>();

  private SparkTransformSettings(Class<? extends ITransformMeta> metaClass) {
    this.metaClass = metaClass;
  }

  public static SparkTransformSettings of(Class<? extends ITransformMeta> metaClass) {
    return new SparkTransformSettings(metaClass);
  }

  /** Settings the handler reads and does as the transform does. */
  public SparkTransformSettings read(String... paths) {
    Collections.addAll(read, paths);
    return this;
  }

  /**
   * Settings the handler has no Spark expression for: when one of them applies, the transform runs
   * as Hop's own transform.
   */
  public SparkTransformSettings declined(String... paths) {
    Collections.addAll(declined, paths);
    return this;
  }

  /**
   * Settings that only change the output fields: the handler gives the fields of the transform's
   * own getFields().
   */
  public SparkTransformSettings outputFields(String... paths) {
    Collections.addAll(outputFields, paths);
    return this;
  }

  /** Settings Hop's own transform applies: the handler has it compute the values on the driver. */
  public SparkTransformSettings byHop(String... paths) {
    Collections.addAll(byHop, paths);
    return this;
  }

  /**
   * Settings that don't change the rows on Spark, such as the folder of temporary files Spark
   * doesn't write.
   */
  public SparkTransformSettings noEffect(String... paths) {
    Collections.addAll(noEffect, paths);
    return this;
  }

  /**
   * Settings the handler gives a known other result for, and how: kept natively because the
   * difference is small or Hop's transform on Spark gives no better result.
   */
  public SparkTransformSettings differs(String how, String... paths) {
    for (String path : paths) {
      differences.put(path, how);
    }
    return this;
  }

  /** Every setting the handler takes into account, whatever it does with it. */
  public Set<String> covered() {
    Set<String> all = new TreeSet<>();
    all.addAll(read);
    all.addAll(declined);
    all.addAll(outputFields);
    all.addAll(byHop);
    all.addAll(noEffect);
    all.addAll(differences.keySet());
    return all;
  }
}
