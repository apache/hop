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

package org.apache.hop.core.config.plugin;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;

/**
 * The class implementing this interface has a bunch of Picocli @Option annotations These options
 * have values. Typically this method recognizes the option, takes the arguments it needs and
 * handles the option.
 */
public interface IConfigOptions {

  boolean handleOption(
      ILogChannel log, IHasHopMetadataProvider metadataProvider, IVariables variables)
      throws HopException;

  /**
   * Optional fully qualified name of a widgets listener with a public constructor taking {@link
   * IConfigOptions}. The configuration editor loads it through the plugin's class loader so the CLI
   * can discover the options without hop-ui. By default the editor checks the model itself.
   */
  default String getGuiWidgetsListenerClassName() {
    return null;
  }
}
