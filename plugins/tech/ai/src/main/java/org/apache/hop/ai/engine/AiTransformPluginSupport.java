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

package org.apache.hop.ai.engine;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Loads transform plugin metadata with plugin defaults for AI proposal application. */
public final class AiTransformPluginSupport {

  private static final Class<?> PKG = AiTransformPluginSupport.class;

  private AiTransformPluginSupport() {}

  public static ITransformMeta loadTransformMeta(String pluginId) throws HopException {
    ITransformMeta meta;
    try {
      meta =
          PluginRegistry.getInstance()
              .loadClass(TransformPluginType.class, pluginId, ITransformMeta.class);
    } catch (Exception e) {
      throw cannotLoad(pluginId, e);
    }
    if (meta == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "AiTransformPluginSupport.UnknownPlugin", pluginId));
    }
    try {
      meta.setDefault();
    } catch (Exception e) {
      throw cannotLoad(pluginId, e);
    }
    return meta;
  }

  private static HopException cannotLoad(String pluginId, Exception cause) {
    return new HopException(
        BaseMessages.getString(PKG, "AiTransformPluginSupport.CannotLoad", pluginId), cause);
  }

  public static TransformMeta newTransformMeta(String pluginId, String name, ITransformMeta meta) {
    return new TransformMeta(pluginId, name, meta);
  }
}
