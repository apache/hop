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

package org.apache.hop.www.async;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;

@HopMetadata(
    key = "async-web-service",
    name = "i18n::AsyncWebService.name",
    description = "i18n::AsyncWebService.description",
    image = "ui/images/server.svg",
    category = HopMetadataCategory.SERVERS,
    documentationUrl = "/metadata-types/async-web-service.html",
    hopMetadataPropertyType = HopMetadataPropertyType.SERVER_WEB_SERVICE_ASYNC)
@Getter
@Setter
public class AsyncWebService extends HopMetadataBase implements IHopMetadata {
  private static final Class<?> PKG = AsyncWebService.class;
  private static final Set<String> TRUE_VALUES = Set.of("Y", "YES", "TRUE", "T", "1");
  private static final Set<String> FALSE_VALUES = Set.of("N", "NO", "FALSE", "F", "0");

  @HopMetadataProperty private boolean enabled;

  /**
   * Optional expression, for example <code>${ASYNC_SERVICE_ENABLED}</code>, that decides whether
   * the service is enabled. When it resolves to a value, that value takes precedence over the
   * <code>enabled</code> checkbox.
   */
  @HopMetadataProperty private String enabledVariable;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.WORKFLOW_FILE)
  private String filename;

  @HopMetadataProperty private String statusVariables;
  @HopMetadataProperty private String bodyContentVariable;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.WORKFLOW_RUN_CONFIG)
  private String runConfigurationName;

  @HopMetadataProperty private String headerContentVariable;

  public AsyncWebService() {
    this.enabled = true;
    this.bodyContentVariable = "ASYNC_CONTENT";
  }

  public AsyncWebService(
      String name,
      boolean enabled,
      String filename,
      String statusVariables,
      String bodyContentVariable,
      String runConfigurationName,
      String headerContentVariable) {
    super(name);
    this.enabled = enabled;
    this.filename = filename;
    this.statusVariables = statusVariables;
    this.bodyContentVariable = bodyContentVariable;
    this.runConfigurationName = runConfigurationName;
    this.headerContentVariable = headerContentVariable;
  }

  /**
   * Decides whether the service is enabled. When the enabled variable expression resolves to a
   * value, that value decides: Y, YES, TRUE, T or 1 means enabled, N, NO, FALSE, F or 0 means
   * disabled (case-insensitive, surrounding spaces ignored). When the expression is empty, or
   * refers to a variable that is not set or is empty, the checkbox decides.
   *
   * @param variables the variables to resolve the expression with
   * @return true if the service is enabled
   * @throws HopException if the expression resolves to any other value
   */
  public boolean resolveEnabled(IVariables variables) throws HopException {
    if (StringUtils.isEmpty(enabledVariable)) {
      return enabled;
    }
    String value = Const.trim(variables.resolve(enabledVariable));
    if (StringUtils.isEmpty(value) || StringUtil.containsVariableToken(value)) {
      // Empty, or a variable that is not set: the checkbox decides
      return enabled;
    }
    String upper = value.toUpperCase(Locale.ROOT);
    if (TRUE_VALUES.contains(upper)) {
      return true;
    }
    if (FALSE_VALUES.contains(upper)) {
      return false;
    }
    throw new HopException(
        BaseMessages.getString(
            PKG, "AsyncWebService.Exception.EnabledVariableInvalid", value, enabledVariable));
  }

  /**
   * Split the status variables parameter using a comma (,) separator
   *
   * @param variables To resolve any variables used
   * @return The list of status variables
   */
  public List<String> getStatusVariablesList(IVariables variables) {
    List<String> list = new ArrayList<>();
    String realVars = variables.resolve(statusVariables);
    if (StringUtils.isNotEmpty(realVars)) {
      String[] vars = realVars.split(",");
      for (String var : vars) {
        list.add(Const.trim(var));
      }
    }
    return list;
  }
}
