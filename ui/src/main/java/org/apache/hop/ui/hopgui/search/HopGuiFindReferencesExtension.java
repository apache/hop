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

package org.apache.hop.ui.hopgui.search;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.search.ISearchResult;
import org.apache.hop.core.variables.IVariables;

/**
 * Payload for {@link HopExtensionPoint#HopGuiFindReferences}: the pipeline or workflow file whose
 * references are being searched, the variables to resolve paths against, and the mutable list of
 * {@link ISearchResult}s that plugins can append to.
 *
 * <p>Each result added by a listener should carry an {@link org.apache.hop.core.search.ISearchable}
 * with a search callback so double-clicking it in the results tab opens the referencing object.
 */
@Getter
public class HopGuiFindReferencesExtension {

  /** Path of the pipeline or workflow file whose references are being searched. */
  private final String filePath;

  /** Variables used to resolve file paths (for example {@code ${PROJECT_HOME}}). */
  private final IVariables variables;

  /**
   * Mutable list of search results built so far; listeners add their own {@link ISearchResult}
   * entries to it.
   */
  private final List<ISearchResult> results;

  public HopGuiFindReferencesExtension(
      String filePath, IVariables variables, List<ISearchResult> results) {
    this.filePath = filePath;
    this.variables = variables;
    this.results = results == null ? new ArrayList<>() : results;
  }
}
