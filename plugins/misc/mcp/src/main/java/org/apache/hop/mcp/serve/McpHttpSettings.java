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

package org.apache.hop.mcp.serve;

import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.UnknownHostException;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.mcp.config.McpConfiguration;

/**
 * Where {@code hop mcp serve} listens over HTTP and which tokens it accepts, resolved and checked.
 *
 * @param host the address to listen on
 * @param port the port to listen on
 * @param resource the URL clients send requests to, as it is told to them
 * @param issuer the issuer tokens have to come from
 * @param audience what the audience of a token has to contain
 * @param jwksUrl where the issuer's signing keys are
 */
public record McpHttpSettings(
    String host, int port, URI resource, String issuer, String audience, URL jwksUrl) {

  /** Where Hop answers MCP requests. A reverse proxy can serve them under another path. */
  public static final String MCP_PATH = "/mcp";

  /** Where Hop serves its protected resource metadata (RFC 9728). */
  public static final String METADATA_PATH = "/.well-known/oauth-protected-resource";

  /**
   * Resolve and check the HTTP settings of a configuration.
   *
   * @param configuration the MCP configuration
   * @param variables to resolve the settings with
   * @return the settings
   * @throws HopException when a setting is missing or invalid, naming it
   */
  public static McpHttpSettings of(McpConfiguration configuration, IVariables variables)
      throws HopException {
    String name = configuration.getName();
    String host =
        StringUtils.defaultIfBlank(
            variables.resolve(configuration.getHttpHost()), McpConfiguration.DEFAULT_HTTP_HOST);
    String portText =
        StringUtils.defaultIfBlank(
            variables.resolve(configuration.getHttpPort()), McpConfiguration.DEFAULT_HTTP_PORT);
    int port = Const.toInt(portText.trim(), -1);
    if (port < 1 || port > 65535) {
      throw new HopException(
          "The port '" + portText + "' of MCP configuration '" + name + "' isn't a port number");
    }
    URI resource = resource(name, variables.resolve(configuration.getResourceUrl()), host, port);
    String issuer = StringUtils.trimToNull(variables.resolve(configuration.getOauthIssuer()));
    if (issuer == null) {
      throw new HopException(
          "MCP configuration '"
              + name
              + "' serves over HTTP without an authorization server: set its issuer");
    }
    String audience =
        StringUtils.defaultIfBlank(
            StringUtils.trimToNull(variables.resolve(configuration.getOauthAudience())),
            resource.toString());
    return new McpHttpSettings(
        host,
        port,
        resource,
        issuer,
        audience,
        jwksUrl(name, variables.resolve(configuration.getOauthJwksUrl())));
  }

  private static URI resource(String name, String configured, String host, int port)
      throws HopException {
    String url = StringUtils.trimToNull(configured);
    if (url == null) {
      if (isWildcard(host)) {
        throw new HopException(
            "MCP configuration '"
                + name
                + "' listens on every address: set the resource URL clients reach it on");
      }
      String authority = host.contains(":") ? "[" + host + "]" : host;
      url = "http://" + authority + ":" + port + MCP_PATH;
    }
    try {
      URI uri = new URI(url);
      if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
          || uri.getHost() == null
          || uri.getRawFragment() != null
          || uri.getRawQuery() != null) {
        throw new URISyntaxException(url, "not an http or https URL without query or fragment");
      }
      return uri;
    } catch (URISyntaxException e) {
      throw new HopException(
          "The resource URL '" + url + "' of MCP configuration '" + name + "' is invalid", e);
    }
  }

  private static URL jwksUrl(String name, String configured) throws HopException {
    String url = StringUtils.trimToNull(configured);
    if (url == null) {
      throw new HopException(
          "MCP configuration '"
              + name
              + "' serves over HTTP without a JWKS URL: set where the issuer publishes its keys");
    }
    try {
      URI uri = new URI(url);
      if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
          || uri.getHost() == null) {
        throw new URISyntaxException(url, "not an http or https URL");
      }
      return uri.toURL();
    } catch (URISyntaxException | MalformedURLException e) {
      throw new HopException(
          "The JWKS URL '" + url + "' of MCP configuration '" + name + "' is invalid", e);
    }
  }

  private static boolean isWildcard(String host) {
    return "0.0.0.0".equals(host) || "::".equals(host);
  }

  /** True when only this machine can reach the address Hop listens on. */
  public boolean isLoopback() {
    try {
      return InetAddress.getByName(host).isLoopbackAddress();
    } catch (UnknownHostException e) {
      return false;
    }
  }

  /**
   * Where clients find the protected resource metadata: the well-known path, followed by the path
   * of the resource URL (RFC 9728, section 3.1).
   */
  public String metadataUrl() {
    String path = StringUtils.defaultString(resource.getRawPath());
    if ("/".equals(path)) {
      path = "";
    }
    return resource.getScheme() + "://" + resource.getRawAuthority() + METADATA_PATH + path;
  }
}
