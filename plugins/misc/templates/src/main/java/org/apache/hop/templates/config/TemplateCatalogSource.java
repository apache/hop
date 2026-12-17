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

package org.apache.hop.templates.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.http.HttpCredentials;
import org.apache.hop.core.http.HttpSecrets;

/**
 * A template catalog Hop reads, as configured in hop-config.json under {@code templates.catalogs}.
 *
 * <p>Credentials are looked up in this order: the entry's own username and password (which may be
 * variables or variable resolver expressions), then {@code HOP_TEMPLATES_<ID>_USERNAME} / {@code
 * _PASSWORD} / {@code _TOKEN}. There is no global pair: a credential belongs to one catalog. They
 * are sent only to the catalog's own scheme, host and port.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateCatalogSource {

  /** The prefix of the credential variables: {@code HOP_TEMPLATES_<ID>_*}. */
  public static final String VARIABLE_PREFIX = "HOP_TEMPLATES";

  private String id;
  private String name;

  /** The catalog file: https, a local file or folder, or http on this machine only. */
  private String url;

  private boolean enabled = true;
  private String username;

  @JsonSerialize(using = HttpSecrets.Serializer.class)
  @JsonDeserialize(using = HttpSecrets.Deserializer.class)
  private String password;

  /** {@code auto} (default), {@code none}, {@code basic} or {@code token}. */
  private String authType = HttpCredentials.AUTH_AUTO;

  /**
   * Where the publisher's public keys are, for signature checks once Hop does them. Added and
   * confirmed together with the catalog.
   */
  private String keysUrl;

  /** Fingerprints of the publisher's keys. */
  private List<String> keyFingerprints = new ArrayList<>();

  public TemplateCatalogSource() {
    // Jackson
  }

  public TemplateCatalogSource(String id, String url) {
    this.id = id;
    this.name = id;
    this.url = url;
  }

  /** The credentials of this catalog as configured right now. */
  public HttpCredentials credentials() {
    return new HttpCredentials(VARIABLE_PREFIX, id, username, password, authType, false, null);
  }

  public String displayName() {
    return name == null || name.isBlank() ? id : name;
  }
}
