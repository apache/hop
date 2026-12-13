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

package org.apache.hop.www.service;

import java.util.Locale;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;

@HopMetadata(
    key = "web-service",
    name = "i18n::WebService.name",
    description = "i18n::WebService.description",
    image = "ui/images/webservice.svg",
    category = HopMetadataCategory.SERVERS,
    documentationUrl = "/hop-server/web-service.html",
    hopMetadataPropertyType = HopMetadataPropertyType.SERVER_WEB_SERVICE)
@Getter
@Setter
public class WebService extends HopMetadataBase implements IHopMetadata {

  private static final Set<String> TRUE_VALUES = Set.of("Y", "YES", "TRUE", "T", "1");
  private static final Set<String> FALSE_VALUES = Set.of("N", "NO", "FALSE", "F", "0");

  @HopMetadataProperty private boolean enabled;

  /**
   * Optional expression, for example <code>${WEB_SERVICE_ENABLED}</code>, that decides whether the
   * service is enabled. When it resolves to a value, that value takes precedence over the <code>
   * enabled</code> checkbox.
   */
  @HopMetadataProperty private String enabledVariable;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.PIPELINE_FILE)
  private String filename;

  @HopMetadataProperty private String transformName;
  @HopMetadataProperty private String fieldName;
  @HopMetadataProperty private String contentType;
  @HopMetadataProperty private String statusCode;
  @HopMetadataProperty private boolean listingStatus;
  @HopMetadataProperty private String bodyContentVariable;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.PIPELINE_RUN_CONFIG)
  private String runConfigurationName;

  @HopMetadataProperty private String headerContentVariable;

  public WebService() {}

  public WebService(
      String name,
      boolean enabled,
      String filename,
      String transformName,
      String fieldName,
      String contentType,
      String statusCode,
      boolean listingStatus,
      String bodyContentVariable,
      String runConfigurationName,
      String headerContentVariable) {
    super(name);
    this.enabled = enabled;
    this.filename = filename;
    this.transformName = transformName;
    this.fieldName = fieldName;
    this.contentType = contentType;
    this.statusCode = statusCode;
    this.listingStatus = listingStatus;
    this.bodyContentVariable = bodyContentVariable;
    this.runConfigurationName = runConfigurationName;
    this.headerContentVariable = headerContentVariable;
  }

  /**
   * Decides whether the service is enabled. When the enabled variable expression resolves to a
   * value, that value decides: Y, YES, TRUE, T or 1 means enabled, N, NO, FALSE, F or 0 means
   * disabled (case-insensitive). When the expression is empty, or refers to a variable that is not
   * set or is empty, the checkbox decides.
   *
   * @param variables the variables to resolve the expression with
   * @return true if the service is enabled
   * @throws WebServiceException if the expression resolves to any other value. The service is then
   *     not served.
   */
  public boolean resolveEnabled(IVariables variables) throws WebServiceException {
    if (Utils.isEmpty(enabledVariable)) {
      return enabled;
    }
    String value = Const.trim(variables.resolve(enabledVariable));
    if (Utils.isEmpty(value) || StringUtil.containsVariableToken(value)) {
      // Empty, or a variable that is not set: the checkbox decides
      return enabled;
    }
    String upperValue = value.toUpperCase(Locale.ROOT);
    if (TRUE_VALUES.contains(upperValue)) {
      return true;
    }
    if (FALSE_VALUES.contains(upperValue)) {
      return false;
    }
    // The resolved value is left out on purpose: the message reaches the HTTP client.
    throw new WebServiceException(
        WebServiceException.Reason.DISABLED,
        "Web service '"
            + getName()
            + "' is disabled: "
            + enabledVariable
            + " does not resolve to a valid value for 'Enabled'. Use Y, YES, TRUE, T or 1 to"
            + " enable the service, N, NO, FALSE, F or 0 to disable it, or leave the variable"
            + " empty to use the checkbox.");
  }
}
