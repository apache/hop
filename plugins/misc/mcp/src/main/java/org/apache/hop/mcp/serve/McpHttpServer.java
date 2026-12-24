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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.json.schema.jackson2.DefaultJsonSchemaValidator;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpStatelessServerFeatures;
import io.modelcontextprotocol.server.McpStatelessSyncServer;
import io.modelcontextprotocol.server.transport.DefaultServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.HttpServletStatelessServerTransport;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.ServerCapabilities;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpFilter;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.eclipse.jetty.ee11.servlet.FilterHolder;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;

/**
 * An MCP server over Streamable HTTP, as an OAuth 2.1 resource server. Every request carries an
 * access token: Hop checks it, and its scopes decide which tools the caller sees and may call.
 * Clients find the authorization server through the protected resource metadata (RFC 9728).
 *
 * <p>The server is stateless: it keeps no MCP sessions, so a request can't be answered on the
 * session of another caller. Hop serves plain HTTP; TLS belongs to a reverse proxy in front.
 */
public final class McpHttpServer implements AutoCloseable {
  /** The transport context key of the caller of a request. */
  static final String CALLER = McpHttpServer.class.getName() + ".caller";

  private static final String BEARER = "Bearer ";

  private final ObjectMapper objectMapper = new ObjectMapper();
  private final McpJsonMapper jsonMapper = new JacksonMcpJsonMapper(objectMapper);
  private final ILogChannel log;
  private final McpHttpSettings settings;
  private final McpTokenVerifier verifier;

  private Server jetty;
  private McpStatelessSyncServer server;
  private Set<McpScope> offered = Set.of();

  /**
   * @param log where to log refused tokens and who calls which tool
   * @param settings where to listen and which tokens to accept
   * @param verifier checks the tokens
   */
  public McpHttpServer(ILogChannel log, McpHttpSettings settings, McpTokenVerifier verifier) {
    this.log = log;
    this.settings = settings;
    this.verifier = verifier;
  }

  /** The JSON mapper the tool definitions are read with. */
  public McpJsonMapper getJsonMapper() {
    return jsonMapper;
  }

  /**
   * Start listening.
   *
   * @param tools the tools to offer, by the scope a caller needs for them
   * @param instructions what to tell a client about the server
   * @throws HopException when the server can't listen, such as on a port in use
   */
  public void start(
      Map<McpScope, List<McpServerFeatures.SyncToolSpecification>> tools, String instructions)
      throws HopException {
    Map<McpScope, McpCallerTools> shared = new EnumMap<>(McpScope.class);
    tools.forEach(
        (scope, specifications) -> shared.put(scope, McpCallerTools.shared(specifications)));
    startForCallers(shared, instructions);
  }

  /**
   * Start listening, with tools that can differ per caller.
   *
   * @param tools the tools to offer, by the scope a caller needs for them
   * @param instructions what to tell a client about the server
   * @throws HopException when the server can't listen, such as on a port in use
   */
  public void startForCallers(Map<McpScope, McpCallerTools> tools, String instructions)
      throws HopException {
    offered = tools.isEmpty() ? Set.of() : Set.copyOf(EnumSet.copyOf(tools.keySet()));
    Map<String, McpScope> scopeOfTool = new HashMap<>();
    List<McpStatelessServerFeatures.SyncToolSpecification> served = new ArrayList<>();
    tools.forEach(
        (scope, callerTools) -> {
          for (McpServerFeatures.SyncToolSpecification specification : callerTools.definitions()) {
            scopeOfTool.put(specification.tool().name(), scope);
            served.add(
                new McpStatelessServerFeatures.SyncToolSpecification(
                    specification.tool(),
                    (context, request) -> call(scope, callerTools, context, request)));
          }
        });

    HttpServletStatelessServerTransport transport =
        HttpServletStatelessServerTransport.builder()
            .jsonMapper(jsonMapper)
            .messageEndpoint(McpHttpSettings.MCP_PATH)
            .contextExtractor(
                request ->
                    request.getAttribute(CALLER) instanceof McpCaller caller
                        ? McpTransportContext.create(Map.of(CALLER, caller))
                        : McpTransportContext.EMPTY)
            // Requests from web pages carry an Origin header: refuse them all.
            .securityValidator(DefaultServerTransportSecurityValidator.builder().build())
            .build();
    // As over STDIO, the JSON mapper and the schema validator are given, not found with a
    // ServiceLoader in the context class loader.
    server =
        McpServer.sync(transport)
            .serverInfo(McpStdioServer.SERVER_NAME, McpStdioServer.version())
            .instructions(instructions)
            .capabilities(ServerCapabilities.builder().tools(false).build())
            .jsonMapper(jsonMapper)
            .jsonSchemaValidator(new DefaultJsonSchemaValidator(objectMapper))
            .addToolFilter((context, tool) -> allows(context, scopeOfTool.get(tool.name())))
            .tools(served)
            .build();

    jetty = new Server();
    HttpConfiguration http = new HttpConfiguration();
    http.setSendServerVersion(false);
    ServerConnector connector = new ServerConnector(jetty, new HttpConnectionFactory(http));
    connector.setHost(settings.host());
    connector.setPort(settings.port());
    jetty.addConnector(connector);
    ServletContextHandler context = new ServletContextHandler("/");
    context.addServlet(new ServletHolder(transport), McpHttpSettings.MCP_PATH);
    context.addFilter(
        new FilterHolder(new BearerFilter()),
        McpHttpSettings.MCP_PATH,
        EnumSet.of(DispatcherType.REQUEST));
    ServletHolder metadata = new ServletHolder(new MetadataServlet());
    context.addServlet(metadata, McpHttpSettings.METADATA_PATH);
    context.addServlet(metadata, McpHttpSettings.METADATA_PATH + "/*");
    jetty.setHandler(context);
    jetty.setStopAtShutdown(true);
    try {
      jetty.start();
    } catch (Exception e) {
      close();
      throw new HopException(
          "Unable to serve MCP on " + settings.host() + ":" + settings.port(), e);
    }
  }

  /** The URL this server answers on locally, with the port it actually listens on. */
  public URI getLocalUrl() {
    ServerConnector connector = (ServerConnector) jetty.getConnectors()[0];
    String host = settings.host().contains(":") ? "[" + settings.host() + "]" : settings.host();
    return URI.create("http://" + host + ":" + connector.getLocalPort() + McpHttpSettings.MCP_PATH);
  }

  /** Wait until the server stops, such as when Hop is stopped. */
  public void join() throws InterruptedException {
    jetty.join();
  }

  @Override
  public void close() {
    if (jetty != null) {
      try {
        jetty.stop();
      } catch (Exception e) {
        log.logError("Unable to stop the MCP HTTP server", e);
      }
    }
    if (server != null) {
      server.close();
    }
  }

  private static boolean allows(McpTransportContext context, McpScope scope) {
    return scope != null
        && context.get(CALLER) instanceof McpCaller caller
        && caller.scopes().contains(scope);
  }

  /**
   * Call a tool for the caller of the request. Hidden tools can still be called by name, so the
   * scope is checked again here.
   */
  CallToolResult call(
      McpScope scope, McpCallerTools tools, McpTransportContext context, CallToolRequest request) {
    if (!allows(context, scope)) {
      return error(
          "The tool "
              + request.name()
              + " needs an access token with the scope '"
              + scope.tokenScope()
              + "'");
    }
    McpCaller caller = (McpCaller) context.get(CALLER);
    log.logBasic(caller.subject() + " calls the tool " + request.name());
    McpServerFeatures.SyncToolSpecification specification;
    try {
      specification =
          tools.forCaller(caller).stream()
              .filter(tool -> request.name().equals(tool.tool().name()))
              .findFirst()
              .orElse(null);
    } catch (HopException e) {
      // HopException wraps its message in line breaks
      return error(StringUtils.strip(e.getMessage()));
    }
    if (specification == null) {
      return error("There is no tool " + request.name());
    }
    // The tools of hop mcp serve don't use the exchange, which a stateless server doesn't have.
    return specification.callHandler().apply(null, request);
  }

  private static CallToolResult error(String message) {
    return CallToolResult.builder()
        .content(List.of(new TextContent(message)))
        .isError(true)
        .build();
  }

  private String scopeList() {
    return offered.stream().sorted().map(McpScope::tokenScope).collect(Collectors.joining(" "));
  }

  /**
   * Answer a request without a valid token, or with too few scopes, with a challenge that tells the
   * client where to find the authorization server (RFC 6750, RFC 9728).
   */
  private void challenge(HttpServletResponse response, int status, String error)
      throws IOException {
    StringBuilder header =
        new StringBuilder(BEARER)
            .append("resource_metadata=\"")
            .append(settings.metadataUrl())
            .append('"');
    if (error != null) {
      header.append(", error=\"").append(error).append('"');
    }
    if (!offered.isEmpty()) {
      header.append(", scope=\"").append(scopeList()).append('"');
    }
    response.setHeader("WWW-Authenticate", header.toString());
    response.setStatus(status);
    response.getOutputStream().close();
  }

  /** Checks the access token of every MCP request before the MCP transport sees it. */
  private final class BearerFilter extends HttpFilter {
    @Override
    protected void doFilter(
        HttpServletRequest request, HttpServletResponse response, FilterChain chain)
        throws IOException, ServletException {
      String authorization = request.getHeader("Authorization");
      String token =
          authorization != null && authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())
              ? StringUtils.trimToNull(authorization.substring(BEARER.length()))
              : null;
      if (token == null) {
        challenge(response, HttpServletResponse.SC_UNAUTHORIZED, null);
        return;
      }
      McpCaller caller;
      try {
        caller = verifier.verify(token);
      } catch (McpTokenVerifier.InvalidTokenException e) {
        if (e.isServerSide()) {
          log.logError("Unable to check an access token: " + e.getMessage());
        } else {
          log.logBasic("Refused an access token: " + e.getMessage());
        }
        challenge(response, HttpServletResponse.SC_UNAUTHORIZED, "invalid_token");
        return;
      }
      Set<McpScope> allowed = EnumSet.noneOf(McpScope.class);
      allowed.addAll(caller.scopes());
      allowed.retainAll(offered);
      if (allowed.isEmpty()) {
        log.logBasic(
            "Refused " + caller.subject() + ": the access token has none of the scopes offered");
        challenge(response, HttpServletResponse.SC_FORBIDDEN, "insufficient_scope");
        return;
      }
      request.setAttribute(CALLER, new McpCaller(caller.subject(), allowed));
      chain.doFilter(request, response);
    }
  }

  /** The protected resource metadata (RFC 9728): open to anyone, it holds no secrets. */
  private final class MetadataServlet extends HttpServlet {
    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response) {
      Map<String, Object> metadata = new LinkedHashMap<>();
      metadata.put("resource", settings.resource().toString());
      metadata.put("authorization_servers", List.of(settings.issuer()));
      metadata.put(
          "scopes_supported", offered.stream().sorted().map(McpScope::tokenScope).toList());
      metadata.put("bearer_methods_supported", List.of("header"));
      metadata.put("resource_name", "Apache Hop");
      response.setStatus(HttpServletResponse.SC_OK);
      response.setContentType("application/json");
      response.setCharacterEncoding(StandardCharsets.UTF_8.name());
      try {
        objectMapper.writeValue(response.getOutputStream(), metadata);
      } catch (IOException e) {
        // The client went away while the metadata was written: there is nothing more to send.
        log.logDebug("Unable to send the protected resource metadata: " + e.getMessage());
      }
    }
  }
}
