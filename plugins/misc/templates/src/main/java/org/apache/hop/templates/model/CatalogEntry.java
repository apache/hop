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

/** One version of one template in a catalog. */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class CatalogEntry {
  private String id;
  private String version;
  private TemplateType type;
  private String title;
  private String description;
  private String licence;
  private List<String> tags = new ArrayList<>();
  private HopVersionRange hop;

  /** The template archive, relative to the catalog or absolute. */
  private String archive;

  /** The SHA-256 of the archive, in hex. Required for an archive. */
  private String sha256;

  /** The size of the archive in bytes, for display. */
  private long size;

  private TemplateAccess access = TemplateAccess.PUBLIC;

  /** Where a user gets access to an entitled template; shown as a link. */
  private String purchaseUrl;

  private TemplateEula eula;
  private TemplateSignature signature;

  /**
   * For a template in a local catalog that points at a folder instead of an archive: the
   * descriptor, relative to the catalog. Used by the samples that ship with Hop.
   */
  private String descriptor;
}
