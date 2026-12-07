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

package org.apache.hop.workflow.actions.checkdatacatalog;

import org.apache.hop.core.gui.plugin.ITypeFilename;
import org.apache.hop.i18n.BaseMessages;

/** The file dialog of the pipeline whose datasets the action checks: Hop pipelines. */
public class CatalogPipelineFilename implements ITypeFilename {
  private static final Class<?> PKG = ActionCheckDataCatalog.class;

  @Override
  public String getDefaultFileExtension() {
    return ".hpl";
  }

  @Override
  public String[] getFilterExtensions() {
    return new String[] {"*.hpl", "*"};
  }

  @Override
  public String[] getFilterNames() {
    return new String[] {
      BaseMessages.getString(PKG, "ActionCheckDataCatalog.Pipeline.Filter.Pipelines"),
      BaseMessages.getString(PKG, "ActionCheckDataCatalog.Pipeline.Filter.All")
    };
  }
}
