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
 *
 */

package org.apache.hop.py4j;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.workflow.actions.success.ActionSuccess;

/** Boots the Hop environment and registers the test plugins the PyHop facade tests need. */
public final class PyHopTestEnvironment {

  private static boolean initialized;

  private PyHopTestEnvironment() {}

  public static synchronized void init() throws HopException {
    if (initialized) {
      return;
    }
    HopEnvironment.init();
    TransformPluginType.getInstance().registerClassPathPlugin(PyHopTestTransformMeta.class);
    ActionPluginType.getInstance().registerClassPathPlugin(ActionSuccess.class);
    MetadataPluginType.getInstance().registerClassPathPlugin(PyHopTestMetadata.class);
    initialized = true;
  }
}
