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

import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.validator.routines.EmailValidator;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mail.common.validation.SmtpSession.SmtpReply;

/**
 * Validates email addresses at a {@link MailValidationLevel}: the format, the domain's mail servers
 * in DNS, and optionally an SMTP probe of the mailbox.
 *
 * <p>One instance serves one transform copy or one action run, from one thread. It caches DNS
 * answers per domain and results per address, and keeps one SMTP session open per mail server, so a
 * stream of addresses at the same domain costs one DNS lookup and one connection. Close it to end
 * those sessions.
 *
 * <p>Port 25 is blocked on many networks. A server that cannot be connected to is not tried again
 * in the same run, and when no mail server at all could be reached for several domains, the mailbox
 * check is skipped for the rest of the run: those addresses get {@link
 * MailValidationStatus#UNKNOWN} instead of waiting for a timeout each.
 */
public class MailAddressValidator implements AutoCloseable {

  private static final Class<?> PKG = MailAddressValidator.class;

  /** Used for the connect and reply timeouts when none is given. */
  public static final int DEFAULT_TIMEOUT_MS = 10_000;

  static final int SMTP_PORT = 25;

  /** Many servers limit the recipients per session; start a new session before that. */
  static final int MAX_RECIPIENTS_PER_SESSION = 50;

  /**
   * Mailbox checks stop when, before any connection succeeded, no mail server could be reached for
   * this many domains (or fixed servers).
   */
  static final int UNREACHABLE_TARGETS_BEFORE_BLOCKED = 3;

  static final int CACHE_SIZE = 10_000;

  private final ILogChannel log;
  private final MailValidationLevel level;
  private final String sender;
  private final String heloName;
  private final int timeoutMs;
  private final IMailDomainResolver resolver;
  private final int smtpPort;

  private final Map<String, MailDomainLookup> domainCache = lruMap();
  private final Map<String, MailValidationResult> addressCache = lruMap();
  private final Map<String, SmtpSession> sessions = new HashMap<>();
  private final Set<String> unreachableServers = new HashSet<>();
  private final Map<String, MailValidationResult> refusingServers = new HashMap<>();
  private final Set<String> unreachableTargets = new HashSet<>();
  private boolean connectedOnce;
  private boolean smtpBlocked;
  private String resolvedHeloName;

  /**
   * @param log where to log what the validator does
   * @param level how far to check each address
   * @param sender the address to use in MAIL FROM for the mailbox check; empty for the null sender
   * @param heloName the name to announce in EHLO; empty for the sender's domain, or this host's
   *     name
   * @param timeoutMs the connect and reply timeout of the mailbox check; 0 or less for {@link
   *     #DEFAULT_TIMEOUT_MS}
   * @throws IllegalArgumentException when the sender or the EHLO name contains characters that do
   *     not belong in an SMTP command
   */
  public MailAddressValidator(
      ILogChannel log, MailValidationLevel level, String sender, String heloName, int timeoutMs) {
    this(log, level, sender, heloName, timeoutMs, new JndiMailDomainResolver(), SMTP_PORT);
  }

  MailAddressValidator(
      ILogChannel log,
      MailValidationLevel level,
      String sender,
      String heloName,
      int timeoutMs,
      IMailDomainResolver resolver,
      int smtpPort) {
    this.log = log;
    this.level = level == null ? MailValidationLevel.SYNTAX : level;
    this.sender = checkCommandArgument(trim(sender));
    this.heloName = checkCommandArgument(trim(heloName));
    this.timeoutMs = timeoutMs > 0 ? timeoutMs : DEFAULT_TIMEOUT_MS;
    this.resolver = resolver;
    this.smtpPort = smtpPort;
  }

  /** Validates an address, looking up the mail servers of its domain. */
  public MailValidationResult validate(String address) {
    return validate(address, null);
  }

  /**
   * Validates an address.
   *
   * @param address the email address
   * @param mailServer for the mailbox check: the server to ask, as {@code host} or {@code
   *     host:port}, instead of the domain's own mail servers. The domain is then not looked up.
   *     Null or empty to use the domain's mail servers.
   * @return the result; never null
   */
  public MailValidationResult validate(String address, String mailServer) {
    if (Utils.isEmpty(address)) {
      return MailValidationResult.invalid(
          BaseMessages.getString(PKG, "MailAddressValidator.Empty"));
    }
    if (!EmailValidator.getInstance().isValid(address)) {
      return MailValidationResult.invalid(
          BaseMessages.getString(PKG, "MailAddressValidator.Malformed", address));
    }
    if (level == MailValidationLevel.SYNTAX) {
      return MailValidationResult.valid();
    }

    String server = level == MailValidationLevel.MAILBOX ? trim(mailServer) : "";
    String cacheKey = server + "\n" + address;
    MailValidationResult cached = addressCache.get(cacheKey);
    if (cached != null) {
      return cached;
    }
    MailValidationResult result = check(address, server);
    addressCache.put(cacheKey, result);
    return result;
  }

  private MailValidationResult check(String address, String server) {
    if (!server.isEmpty()) {
      // A fixed server: often an internal one, for a domain without public MX records.
      return probe(address, server, List.of(ServerAddress.parse(server, smtpPort)));
    }

    String domain = address.substring(address.lastIndexOf('@') + 1).toLowerCase(Locale.ROOT);
    MailDomainLookup lookup = domainCache.computeIfAbsent(domain, resolver::lookup);
    switch (lookup.outcome()) {
      case NO_DOMAIN:
        return MailValidationResult.invalid(
            BaseMessages.getString(PKG, "MailAddressValidator.NoDomain", domain));
      case NO_MAIL:
        return MailValidationResult.invalid(
            BaseMessages.getString(PKG, "MailAddressValidator.NoMail", domain));
      case ERROR:
        return MailValidationResult.unknown(
            BaseMessages.getString(PKG, "MailAddressValidator.DnsError", domain, lookup.message()));
      case HOSTS:
      default:
        break;
    }
    if (level == MailValidationLevel.DOMAIN) {
      return MailValidationResult.valid();
    }

    List<ServerAddress> servers = new ArrayList<>();
    for (String host : lookup.hosts()) {
      servers.add(new ServerAddress(host, smtpPort));
    }
    return probe(address, domain, servers);
  }

  /** Asks the servers of one domain (or one fixed server) in turn until one gives an answer. */
  private MailValidationResult probe(String address, String target, List<ServerAddress> servers) {
    if (smtpBlocked) {
      return MailValidationResult.unknown(
          BaseMessages.getString(PKG, "MailAddressValidator.SmtpBlocked.Row"));
    }

    MailValidationResult undecided = null;
    for (ServerAddress server : servers) {
      if (unreachableServers.contains(server.key())) {
        continue;
      }
      MailValidationResult refused = refusingServers.get(server.key());
      if (refused != null) {
        // Connected before, but the server refused the session: don't wait for it again.
        undecided = refused;
        continue;
      }
      MailValidationResult result = probeServer(server, address);
      if (result == null) {
        // Could not connect; the server is now in unreachableServers.
        continue;
      }
      if (result.status() != MailValidationStatus.UNKNOWN) {
        return result;
      }
      // A deferred or failed answer: another server of the domain may decide.
      undecided = result;
    }
    if (undecided != null) {
      return undecided;
    }

    noteUnreachableTarget(target);
    return MailValidationResult.unknown(
        BaseMessages.getString(PKG, "MailAddressValidator.NoServerReachable", target));
  }

  /**
   * Checks one recipient on one server, reusing that server's session when there is one.
   *
   * @return the result, or null when no connection could be made
   */
  private MailValidationResult probeServer(ServerAddress server, String address) {
    // A reused session may have been closed by the server since; then try once on a new one.
    for (int attempt = 0; attempt < 2; attempt++) {
      SmtpSession session = sessions.get(server.key());
      boolean reused = session != null;
      if (session == null) {
        try {
          if (log.isDebug()) {
            log.logDebug(
                BaseMessages.getString(PKG, "MailAddressValidator.Connecting", server.key()));
          }
          session = SmtpSession.open(server.host(), server.port(), timeoutMs, heloName());
          connectedOnce = true;
          sessions.put(server.key(), session);
        } catch (SmtpSession.ConnectException e) {
          unreachableServers.add(server.key());
          if (log.isDetailed()) {
            log.logDetailed(
                BaseMessages.getString(
                    PKG, "MailAddressValidator.ServerUnreachable", server.key(), e.getMessage()));
          }
          return null;
        } catch (IOException e) {
          // Connected, but the server refused the session (greeting or EHLO) or went silent.
          // Servers that slow down unknown clients would cost a timeout per address, so this
          // server is not asked again in this run.
          connectedOnce = true;
          MailValidationResult refused =
              MailValidationResult.unknown(
                  BaseMessages.getString(
                      PKG, "MailAddressValidator.ServerError", server.key(), e.getMessage()));
          refusingServers.put(server.key(), refused);
          return refused;
        }
      }

      try {
        SmtpReply reply = session.checkRecipient(sender, address);
        if (reply.isClosing() || session.getRecipientsChecked() >= MAX_RECIPIENTS_PER_SESSION) {
          closeSession(server.key());
        }
        if (reply.isPositive()) {
          return MailValidationResult.valid();
        }
        if (reply.isPermanentFailure()) {
          return MailValidationResult.invalid(
              BaseMessages.getString(
                  PKG, "MailAddressValidator.MailboxRejected", server.key(), address, reply));
        }
        return MailValidationResult.unknown(
            BaseMessages.getString(
                PKG, "MailAddressValidator.MailboxDeferred", server.key(), address, reply));
      } catch (SmtpSession.ReplyException e) {
        // The server rejected the sender: that says nothing about the recipient.
        closeSession(server.key());
        return MailValidationResult.unknown(
            BaseMessages.getString(
                PKG, "MailAddressValidator.ServerError", server.key(), e.getMessage()));
      } catch (IOException e) {
        closeSession(server.key());
        if (!reused) {
          return MailValidationResult.unknown(
              BaseMessages.getString(
                  PKG, "MailAddressValidator.ServerError", server.key(), e.getMessage()));
        }
      }
    }
    return MailValidationResult.unknown(
        BaseMessages.getString(PKG, "MailAddressValidator.ConnectionLost", server.key()));
  }

  private void noteUnreachableTarget(String target) {
    if (connectedOnce || smtpBlocked) {
      return;
    }
    unreachableTargets.add(target);
    if (unreachableTargets.size() >= UNREACHABLE_TARGETS_BEFORE_BLOCKED) {
      smtpBlocked = true;
      log.logMinimal(
          BaseMessages.getString(
              PKG,
              "MailAddressValidator.SmtpBlocked.Log",
              String.valueOf(unreachableTargets.size())));
    }
  }

  private String heloName() {
    if (resolvedHeloName == null) {
      if (!heloName.isEmpty()) {
        resolvedHeloName = heloName;
      } else if (sender.indexOf('@') > 0 && sender.indexOf('@') < sender.length() - 1) {
        resolvedHeloName = sender.substring(sender.lastIndexOf('@') + 1);
      } else {
        resolvedHeloName = localHostName();
      }
    }
    return resolvedHeloName;
  }

  private static String localHostName() {
    try {
      return InetAddress.getLocalHost().getCanonicalHostName();
    } catch (IOException e) {
      return "localhost";
    }
  }

  private void closeSession(String key) {
    SmtpSession session = sessions.remove(key);
    if (session != null) {
      session.close();
    }
  }

  /** Ends the open SMTP sessions. */
  @Override
  public void close() {
    for (SmtpSession session : sessions.values()) {
      session.close();
    }
    sessions.clear();
  }

  /** True once the mailbox check was given up because port 25 seems to be blocked. */
  public boolean isSmtpBlocked() {
    return smtpBlocked;
  }

  private static String trim(String value) {
    return value == null ? "" : value.trim();
  }

  private static String checkCommandArgument(String value) {
    for (char c : value.toCharArray()) {
      if (c == '\r' || c == '\n' || c == '<' || c == '>' || Character.isWhitespace(c)) {
        throw new IllegalArgumentException(
            BaseMessages.getString(PKG, "MailAddressValidator.InvalidSetting", value));
      }
    }
    return value;
  }

  private static <V> Map<String, V> lruMap() {
    return new LinkedHashMap<>(16, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<String, V> eldest) {
        return size() > CACHE_SIZE;
      }
    };
  }

  /** A mail server and port. */
  record ServerAddress(String host, int port) {

    String key() {
      return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
    }

    /**
     * Parses {@code host}, {@code host:port}, {@code [ipv6]} or {@code [ipv6]:port}. A bare IPv6
     * address (more than one colon) is a host without a port.
     */
    static ServerAddress parse(String value, int defaultPort) {
      String text = value.trim();
      if (text.startsWith("[")) {
        int end = text.indexOf(']');
        if (end > 0) {
          String host = text.substring(1, end);
          String rest = text.substring(end + 1);
          return new ServerAddress(
              host, rest.startsWith(":") ? port(rest.substring(1), defaultPort) : defaultPort);
        }
      }
      int colon = text.indexOf(':');
      if (colon > 0 && colon == text.lastIndexOf(':')) {
        return new ServerAddress(
            text.substring(0, colon), port(text.substring(colon + 1), defaultPort));
      }
      return new ServerAddress(text, defaultPort);
    }

    private static int port(String text, int defaultPort) {
      try {
        int port = Integer.parseInt(text.trim());
        return port > 0 && port < 65536 ? port : defaultPort;
      } catch (NumberFormatException e) {
        return defaultPort;
      }
    }
  }
}
