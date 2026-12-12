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
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * A plain SMTP conversation with one mail server, used to ask whether it accepts a recipient. No
 * message is ever sent: every check ends with RSET, and the session ends with QUIT.
 *
 * <p>One session checks several recipients, so a stream of addresses at the same domain opens one
 * connection instead of one per address.
 */
class SmtpSession implements Closeable {

  /** Thrown when no TCP connection could be made: refused, timed out, or unknown host. */
  static class ConnectException extends IOException {
    ConnectException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** Thrown when the server answers a command other than the recipient check with an error. */
  static class ReplyException extends IOException {
    private final transient SmtpReply reply;

    ReplyException(String command, SmtpReply reply) {
      super(command + ": " + reply);
      this.reply = reply;
    }

    SmtpReply getReply() {
      return reply;
    }
  }

  /** One SMTP reply: the code and the text of its last line. */
  record SmtpReply(int code, String text) {
    boolean isPositive() {
      return code >= 200 && code < 300;
    }

    boolean isPermanentFailure() {
      return code >= 500 && code < 600;
    }

    /** 421: the server is closing the connection. */
    boolean isClosing() {
      return code == 421;
    }

    @Override
    public String toString() {
      return code + " " + text;
    }
  }

  private final Socket socket;
  private final BufferedReader reader;
  private final Writer writer;
  private int recipientsChecked;

  private SmtpSession(Socket socket) throws IOException {
    this.socket = socket;
    this.reader =
        new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
    this.writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
  }

  /**
   * Connects, reads the greeting and introduces this client.
   *
   * @param host the mail server
   * @param port its SMTP port
   * @param timeoutMs the connect timeout and the timeout for each reply
   * @param heloName the name this client announces in EHLO or HELO
   * @throws ConnectException when no connection could be made
   * @throws IOException when the server refuses the session or the connection breaks
   */
  static SmtpSession open(String host, int port, int timeoutMs, String heloName)
      throws IOException {
    Socket socket = new Socket();
    try {
      socket.connect(new InetSocketAddress(host, port), timeoutMs);
    } catch (IOException e) {
      closeQuietly(socket);
      throw new ConnectException(host + ":" + port + ": " + e.getMessage(), e);
    }

    SmtpSession session = null;
    try {
      socket.setSoTimeout(timeoutMs);
      session = new SmtpSession(socket);
      SmtpReply greeting = session.readReply();
      if (greeting.code() != 220) {
        throw new ReplyException("connect", greeting);
      }
      SmtpReply hello = session.command("EHLO " + heloName);
      if (!hello.isPositive()) {
        // A server without ESMTP support still knows HELO.
        hello = session.command("HELO " + heloName);
        if (!hello.isPositive()) {
          throw new ReplyException("HELO", hello);
        }
      }
      return session;
    } catch (IOException | RuntimeException e) {
      if (session != null) {
        session.close();
      } else {
        closeQuietly(socket);
      }
      throw e;
    }
  }

  /**
   * Asks whether the server accepts mail for a recipient, then resets the transaction.
   *
   * @param sender the reverse path, or an empty string for the null sender {@code <>}
   * @param recipient the address to check
   * @return the server's reply to RCPT TO
   * @throws ReplyException when the server rejects the sender
   * @throws IOException when the connection breaks
   */
  SmtpReply checkRecipient(String sender, String recipient) throws IOException {
    SmtpReply mailFrom = command("MAIL FROM:<" + sender + ">");
    if (!mailFrom.isPositive()) {
      throw new ReplyException("MAIL FROM", mailFrom);
    }
    SmtpReply rcptTo = command("RCPT TO:<" + recipient + ">");
    recipientsChecked++;
    if (!rcptTo.isClosing()) {
      SmtpReply reset = command("RSET");
      if (!reset.isPositive()) {
        throw new ReplyException("RSET", reset);
      }
    }
    return rcptTo;
  }

  int getRecipientsChecked() {
    return recipientsChecked;
  }

  /** Says QUIT when the connection still works, and closes it. */
  @Override
  public void close() {
    if (!socket.isClosed()) {
      try {
        command("QUIT");
      } catch (IOException e) {
        // The connection is closed below either way.
      }
    }
    closeQuietly(socket);
  }

  private SmtpReply command(String line) throws IOException {
    writer.write(line);
    writer.write("\r\n");
    writer.flush();
    return readReply();
  }

  /** Reads a reply, which may span several lines: {@code 250-first}, ..., {@code 250 last}. */
  private SmtpReply readReply() throws IOException {
    while (true) {
      String line = reader.readLine();
      if (line == null) {
        throw new EOFException("The mail server closed the connection");
      }
      if (line.length() < 3) {
        throw new IOException("Unexpected reply from the mail server: " + line);
      }
      int code;
      try {
        code = Integer.parseInt(line.substring(0, 3));
      } catch (NumberFormatException e) {
        throw new IOException("Unexpected reply from the mail server: " + line, e);
      }
      boolean lastLine = line.length() == 3 || line.charAt(3) != '-';
      if (lastLine) {
        return new SmtpReply(code, line.length() > 4 ? line.substring(4) : "");
      }
    }
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      // Nothing left to do with this socket.
    }
  }
}
