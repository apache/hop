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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.LogChannel;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.junit.jupiter.api.Test;

class ServerRequestOwnerTest {
  @Test
  void requestsOutsideWebServerHaveNoOwner() {
    final var request = mock(HttpServletRequest.class);
    assertNull(ServerRequestOwner.get(request));
    when(request.getAttribute(ServerRequestOwner.ATTRIBUTE)).thenReturn("not an owner");
    assertNull(ServerRequestOwner.get(request));
  }

  @Test
  void jettyOwnerReachesServletWithoutAnObservationConsumer() throws Exception {
    final var observed = new AtomicReference<HopLifecycle.Owner>();
    try (var owner = HopLifecycle.openOwner(HopLifecycle.OWNER_WEB_SERVER);
        var client = HttpClient.newHttpClient()) {
      final var server = new Server();
      final var connector = new ServerConnector(server);
      connector.setHost("127.0.0.1");
      connector.setPort(0);
      server.addConnector(connector);
      final var context = new ServletContextHandler("/");
      context.addServlet(
          new ServletHolder(
              new HttpServlet() {
                @Override
                protected void doGet(
                    final HttpServletRequest request, final HttpServletResponse response) {
                  observed.set(ServerRequestOwner.get(request));
                  response.setStatus(HttpServletResponse.SC_NO_CONTENT);
                }
              }),
          "/*");
      server.setHandler(
          ServerRequestObservation.wrap(context, new LogChannel("owner-test"), owner));
      try {
        server.start();
        final var request =
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + connector.getLocalPort() + "/"))
                .timeout(Duration.ofSeconds(10))
                .build();
        assertEquals(
            204, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        assertSame(owner, observed.get());
        owner.close();
        observed.set(null);
        assertEquals(
            204, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        assertSame(owner, observed.get(), "Late requests must retain the closed server generation");
      } finally {
        server.stop();
        server.destroy();
      }
    }
  }
}
