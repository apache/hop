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

package org.apache.hop.www;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Set;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.server.HopServerMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Runs a {@link WebServer} with the real servlets and a web app name, as hop-server.xml sets it,
 * and checks that the server answers under the web app path as well as at the root (issue #8914).
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class WebAppPathHandlerTest {

  private static final String HOST_NAME = "localhost";
  private static final String USERNAME = "cluster";
  private static final String PASSWORD = "cluster-password";

  private static final int OK = 200;
  private static final int UNAUTHORIZED = 401;
  private static final int NOT_FOUND = 404;

  private static final String STATUS = GetStatusServlet.CONTEXT_PATH + "/?xml=Y";
  private static final String API_TYPES = "/hop/api/v1/metadata/types";

  private WebServer webServer;
  private HopServerMeta hopServer;
  private int port;

  @BeforeAll
  static void initHop() throws Exception {
    // Registers the servlet plugins that WebServer mounts.
    HopEnvironment.init();
  }

  @AfterEach
  void tearDown() {
    if (webServer != null) {
      webServer.stop();
      webServer = null;
    }
  }

  @Test
  void servesUnderTheWebAppPathAndAtTheRoot() throws Exception {
    startServer("myapp", false, null);

    assertEquals(OK, get("/myapp" + STATUS).statusCode());
    assertEquals(OK, get(STATUS).statusCode());
    assertEquals(OK, get("/myapp" + API_TYPES).statusCode());
    assertEquals(OK, get(API_TYPES).statusCode());
    assertEquals(OK, get("/myapp/").statusCode());
    assertEquals(OK, get("/myapp").statusCode());
    assertEquals(OK, get("/").statusCode());

    assertEquals(NOT_FOUND, get("/other" + STATUS).statusCode());
    assertEquals(NOT_FOUND, get("/myappx" + STATUS).statusCode());
    assertEquals(NOT_FOUND, get("/myapp/myapp" + STATUS).statusCode());
  }

  @Test
  void pagesLinkUnderTheWebAppPath() throws Exception {
    startServer("myapp", false, null);

    String root = get("/myapp/").body();
    assertTrue(root.contains("href=\"/myapp/hop/status\""), root);
    assertTrue(root.contains("/myapp/static/"), root);

    String status = get("/myapp" + GetStatusServlet.CONTEXT_PATH + "/").body();
    assertTrue(status.contains("/myapp/static/"), status);
    assertFalse(status.contains("\"/static/"), status);
    assertFalse(status.contains("'/hop/"), status);

    // Behind a proxy that removes /myapp the request arrives without it: the links still need it.
    String viaStrippingProxy = get(GetStatusServlet.CONTEXT_PATH + "/").body();
    assertTrue(viaStrippingProxy.contains("/myapp/static/"), viaStrippingProxy);
    assertFalse(viaStrippingProxy.contains("\"/static/"), viaStrippingProxy);
  }

  @Test
  void aRemoteClientWithTheSameWebAppNameReachesTheServer() throws Exception {
    startServer("myapp", false, null);

    HopServerMeta clientMeta =
        new HopServerMeta("client", HOST_NAME, "" + port, USERNAME, PASSWORD);
    clientMeta.setWebAppName("myapp");
    HopServerStatus status =
        new RemoteHopServer(clientMeta).requestServerStatus(Variables.getADefaultVariableSpace());
    assertEquals("Online", status.getStatusDescription());
  }

  @Test
  void webAppNameCanBeAPathAndAVariable() throws Exception {
    startServer("${HOP_SERVER_APP}", false, "/etl/prod/");

    assertEquals(OK, get("/etl/prod" + STATUS).statusCode());
    assertEquals(NOT_FOUND, get("/etl" + STATUS).statusCode());
    assertEquals(NOT_FOUND, get("/prod" + STATUS).statusCode());
  }

  /** A web app name of hop must not take /hop/status away from clients without one. */
  @Test
  void webAppNameHopKeepsTheRootPathsWorking() throws Exception {
    startServer("hop", false, null);

    assertEquals(OK, get("/hop" + STATUS).statusCode());
    assertEquals(OK, get(STATUS).statusCode());
    assertEquals(OK, get("/hop" + API_TYPES).statusCode());
    assertEquals(OK, get(API_TYPES).statusCode());
    assertEquals(OK, get("/hop/").statusCode());
  }

  @Test
  void authenticationStillAppliesUnderTheWebAppPath() throws Exception {
    startServer("myapp", true, null);

    assertEquals(UNAUTHORIZED, get("/myapp" + STATUS).statusCode());
    assertEquals(UNAUTHORIZED, get("/myapp" + API_TYPES).statusCode());
    assertEquals(OK, get("/myapp" + STATUS, true).statusCode());
    assertEquals(OK, get(STATUS, true).statusCode());
  }

  /** Servers used to start with any web app name: an invalid one is logged and ignored. */
  @Test
  void anInvalidWebAppNameIsIgnored() throws Exception {
    startServer("my app", false, null);

    assertEquals(OK, get(STATUS).statusCode());
    assertEquals(NOT_FOUND, get("/my%20app" + STATUS).statusCode());
  }

  /** The same goes for a variable that is not set. */
  @Test
  void anUnresolvedVariableIsIgnored() throws Exception {
    startServer("${HOP_SERVER_APP}", false, null);

    assertEquals(OK, get(STATUS).statusCode());
  }

  @Test
  void stripsOnlyAWholeLeadingWebAppPath() {
    WebAppPathHandler handler =
        new WebAppPathHandler(null, "/myapp", Set.of("hop", "shutdown", "static"));
    assertEquals("/hop/status/", handler.stripWebAppPath("/myapp/hop/status/"));
    assertEquals("/", handler.stripWebAppPath("/myapp"));
    assertEquals("/", handler.stripWebAppPath("/myapp/"));
    assertNull(handler.stripWebAppPath("/hop/status/"));
    assertNull(handler.stripWebAppPath("/myappx/hop/status/"));
    assertNull(handler.stripWebAppPath("/x/myapp/hop/status/"));
    assertNull(handler.stripWebAppPath(null));

    WebAppPathHandler hop = new WebAppPathHandler(null, "/hop", Set.of("hop", "static"));
    assertEquals("/hop/status/", hop.stripWebAppPath("/hop/hop/status/"));
    assertEquals("/static/x.css", hop.stripWebAppPath("/hop/static/x.css"));
    assertNull(hop.stripWebAppPath("/hop/status/"));
    assertNull(hop.stripWebAppPath("/hop/api/v1/metadata/types"));
  }

  /**
   * Start a server the way hop-server.xml configures one.
   *
   * @param webAppName the web app name in the server configuration
   * @param enableAuth whether basic authentication is on
   * @param appVariable the value of ${HOP_SERVER_APP} in the server's variables, or null
   */
  private void startServer(String webAppName, boolean enableAuth, String appVariable)
      throws Exception {
    hopServer = new HopServerMeta("test", HOST_NAME, "0", USERNAME, PASSWORD);
    hopServer.setEnableAuth(enableAuth);
    hopServer.setWebAppName(webAppName);

    HopServerConfig serverConfig = new HopServerConfig(hopServer);
    IVariables variables = serverConfig.getVariables();
    if (appVariable != null) {
      variables.setVariable("HOP_SERVER_APP", appVariable);
    }

    PipelineMap pipelineMap = new PipelineMap();
    pipelineMap.setHopServerConfig(serverConfig);
    WorkflowMap workflowMap = new WorkflowMap();
    workflowMap.setHopServerConfig(serverConfig);

    port = freePort();
    webServer =
        new WebServer(
            new LogChannel("web-app-path-test"), pipelineMap, workflowMap, HOST_NAME, port, null);
    webServer.start();
  }

  private HttpResponse<String> get(String path) throws Exception {
    return get(path, false);
  }

  private HttpResponse<String> get(String path, boolean authenticate) throws Exception {
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(URI.create("http://" + HOST_NAME + ":" + port + path))
            .timeout(Duration.ofSeconds(30))
            .GET();
    if (authenticate) {
      String credentials = USERNAME + ":" + PASSWORD;
      builder.header(
          "Authorization",
          "Basic "
              + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
    }
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
