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
package org.apache.hop.core.vectorstore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.Test;

class VectorStoreHttpClientTest {

  @Test
  void testAHeaderValueIsSentWithoutTrailingNewline() throws Exception {
    // An API key read from a file or a secret often ends with a newline.
    AtomicReference<String> received = new AtomicReference<>();
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          received.set(exchange.getRequestHeaders().getFirst("api-key"));
          byte[] body = "{}".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    try (VectorStoreHttpClient client =
        new VectorStoreHttpClient(
            "http://127.0.0.1:" + server.getAddress().getPort(),
            Map.of("api-key", "s3cret\n"),
            Duration.ofSeconds(5))) {
      assertEquals(200, client.send("GET", "/", null).status());
    } finally {
      server.stop(0);
    }
    assertEquals("s3cret", received.get());
  }

  @Test
  void testAnInvalidHeaderValueIsNotInTheError() {
    try (VectorStoreHttpClient client =
        new VectorStoreHttpClient(
            "http://127.0.0.1:1", Map.of("api-key", "s3c\nret"), Duration.ofSeconds(5))) {
      HopException e = assertThrows(HopException.class, () -> client.send("GET", "/", null));
      assertTrue(e.getMessage().contains("api-key"), e.getMessage());
      assertFalse(e.getMessage().contains("s3c"), e.getMessage());
      assertNull(e.getCause());
    }
  }
}
