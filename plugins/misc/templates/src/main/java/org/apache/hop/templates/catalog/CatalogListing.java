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

package org.apache.hop.templates.catalog;

import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.model.TemplateCatalog;

/** A catalog as read from its source, or the reason it could not be read. */
@Getter
@AllArgsConstructor
public class CatalogListing {
  private final TemplateCatalogSource source;

  /** The catalog file the entries are relative to. */
  private final String location;

  /** The catalog, or {@code null} when it could not be read. */
  private final TemplateCatalog catalog;

  /** Why the catalog could not be read, or {@code null}. */
  private final String error;

  /**
   * The location as configured, with its variables unresolved. This is what a project may store: a
   * variable can carry a secret, such as a token in the query string.
   */
  public String getConfiguredUrl() {
    return source.getUrl();
  }
}
