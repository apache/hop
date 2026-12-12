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

package org.apache.hop.mail.common.validation;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A minimal SMTP server on 127.0.0.1 for tests: it answers RCPT TO from a table of replies and
 * counts connections and commands. Nothing is ever delivered.
 */
class FakeSmtpServer implements Closeable {

  private final ServerSocket serverSocket;
  private final Thread acceptThread;
  private final Map<String, String> rcptReplies = new ConcurrentHashMap<>();
  private final List<String> commands = new CopyOnWriteArrayList<>();
  private final AtomicInteger connections = new AtomicInteger();
  private volatile String defaultRcptReply = "550 5.1.1 No such user";
  private volatile String mailFromReply = "250 OK";
  private volatile String greeting = "220 fake.test ESMTP";
  private volatile boolean closeAfterEachRecipient;

  FakeSmtpServer() throws IOException {
    serverSocket = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
    acceptThread = new Thread(this::acceptLoop, "fake-smtp");
    acceptThread.setDaemon(true);
    acceptThread.start();
  }

  int getPort() {
    return serverSocket.getLocalPort();
  }

  /** The reply to {@code RCPT TO:<address>}, such as {@code 250 OK}. */
  FakeSmtpServer reply(String address, String reply) {
    rcptReplies.put(address, reply);
    return this;
  }

  FakeSmtpServer mailFromReply(String reply) {
    this.mailFromReply = reply;
    return this;
  }

  FakeSmtpServer greeting(String greeting) {
    this.greeting = greeting;
    return this;
  }

  /** Drops the connection after each recipient, like a server that closes idle sessions. */
  FakeSmtpServer closeAfterEachRecipient() {
    this.closeAfterEachRecipient = true;
    return this;
  }

  int getConnections() {
    return connections.get();
  }

  List<String> getCommands() {
    return commands;
  }

  long count(String commandPrefix) {
    return commands.stream().filter(c -> c.startsWith(commandPrefix)).count();
  }

  private void acceptLoop() {
    while (!serverSocket.isClosed()) {
      try {
        Socket socket = serverSocket.accept();
        connections.incrementAndGet();
        Thread handler = new Thread(() -> handle(socket), "fake-smtp-session");
        handler.setDaemon(true);
        handler.start();
      } catch (IOException e) {
        return;
      }
    }
  }

  private void handle(Socket socket) {
    try (socket;
        BufferedReader in =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        Writer out = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)) {
      send(out, greeting);
      if (!greeting.startsWith("220")) {
        return;
      }
      String line;
      while ((line = in.readLine()) != null) {
        commands.add(line);
        String upper = line.toUpperCase();
        if (upper.startsWith("EHLO") || upper.startsWith("HELO")) {
          send(out, "250-fake.test\r\n250 SIZE 1000000");
        } else if (upper.startsWith("MAIL FROM:")) {
          send(out, mailFromReply);
        } else if (upper.startsWith("RCPT TO:")) {
          String address = line.substring(line.indexOf('<') + 1, line.lastIndexOf('>'));
          send(out, rcptReplies.getOrDefault(address, defaultRcptReply));
          if (closeAfterEachRecipient) {
            // Answer RSET, then go away without a word.
            if (in.readLine() != null) {
              send(out, "250 OK");
            }
            return;
          }
        } else if (upper.startsWith("RSET")) {
          send(out, "250 OK");
        } else if (upper.startsWith("QUIT")) {
          send(out, "221 Bye");
          return;
        } else {
          send(out, "502 Not implemented");
        }
      }
    } catch (IOException e) {
      // The client went away.
    }
  }

  private static void send(Writer out, String reply) throws IOException {
    out.write(reply);
    out.write("\r\n");
    out.flush();
  }

  @Override
  public void close() throws IOException {
    serverSocket.close();
  }
}
