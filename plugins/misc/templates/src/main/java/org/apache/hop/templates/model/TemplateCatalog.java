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

package org.apache.hop.templates.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;

/**
 * A list of templates that a publisher serves as static files: {@code kind: hop-template-catalog}.
 * Archives are found relative to the catalog.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateCatalog {
  public static final String KIND = "hop-template-catalog";
  public static final String SCHEMA_VERSION = "1.0";

  /** The usual name of a catalog file. */
  public static final String FILENAME = "catalog.yaml";

  private String schemaVersion = SCHEMA_VERSION;
  private String kind = KIND;
  private String title;
  private String description;
  private String publisher;
  private List<CatalogEntry> templates = new ArrayList<>();
}
