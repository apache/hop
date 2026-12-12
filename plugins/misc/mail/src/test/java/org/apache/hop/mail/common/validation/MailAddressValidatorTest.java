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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.mail.common.validation.MailAddressValidator.ServerAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MailAddressValidatorTest {

  /** Loopback, but the fake server only listens on 127.0.0.1: connections are refused. */
  private static final String CLOSED_HOST = "127.0.0.2";

  private static final String OPEN_HOST = "127.0.0.1";

  private static ILogChannel log;

  private FakeSmtpServer server;
  private final Map<String, MailDomainLookup> dns = new HashMap<>();
  private final List<String> lookups = new ArrayList<>();

  @BeforeAll
  static void setUpLogging() {
    HopLogStore.init();
    log = new LogChannel("MailAddressValidatorTest");
  }

  @BeforeEach
  void setUp() throws Exception {
    server = new FakeSmtpServer();
  }

  @AfterEach
  void tearDown() throws Exception {
    server.close();
  }

  private MailAddressValidator validator(MailValidationLevel level) {
    return new MailAddressValidator(
        log, level, "check@sender-example.com", "", 2000, this::lookup, server.getPort());
  }

  private MailDomainLookup lookup(String domain) {
    lookups.add(domain);
    return dns.getOrDefault(domain, MailDomainLookup.noDomain());
  }

  @Test
  void syntaxLevelChecksTheFormatOnly() {
    try (MailAddressValidator validator = validator(MailValidationLevel.SYNTAX)) {
      assertEquals(MailValidationStatus.VALID, validator.validate("user@example.com").status());
      assertEquals(
          MailValidationStatus.VALID,
          validator.validate("first.last+tag@sub.example.org").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("plainstring").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("user@").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("@example.com").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("user@@example.com").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate(null).status());
    }
    assertTrue(lookups.isEmpty());
    assertEquals(0, server.getConnections());
  }

  @Test
  void domainLevelLooksUpTheDomainOnce() {
    dns.put("example.com", MailDomainLookup.hosts(List.of("mx.example.com")));
    dns.put("nomail-example.com", MailDomainLookup.noMail());
    dns.put("broken-example.com", MailDomainLookup.error("timeout"));

    try (MailAddressValidator validator = validator(MailValidationLevel.DOMAIN)) {
      MailValidationResult valid = validator.validate("a@example.com");
      assertEquals(MailValidationStatus.VALID, valid.status());
      assertNull(valid.message());
      assertEquals(MailValidationStatus.VALID, validator.validate("b@Example.COM").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("a@gone-example.com").status());
      assertEquals(
          MailValidationStatus.INVALID, validator.validate("a@nomail-example.com").status());
      MailValidationResult unknown = validator.validate("a@broken-example.com");
      assertEquals(MailValidationStatus.UNKNOWN, unknown.status());
      assertTrue(unknown.message().contains("timeout"), unknown.message());
    }
    assertEquals(
        List.of("example.com", "gone-example.com", "nomail-example.com", "broken-example.com"),
        lookups);
    assertEquals(0, server.getConnections());
  }

  @Test
  void mailboxLevelAsksTheMailServer() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server
        .reply("known@example.com", "250 2.1.5 OK")
        .reply("later@example.com", "451 4.7.1 Try later");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.VALID, validator.validate("known@example.com").status());
      MailValidationResult rejected = validator.validate("nobody@example.com");
      assertEquals(MailValidationStatus.INVALID, rejected.status());
      assertTrue(rejected.message().contains("550"), rejected.message());
      assertEquals(MailValidationStatus.UNKNOWN, validator.validate("later@example.com").status());
    }
    // One session for the three addresses, each check reset, and a polite goodbye.
    assertEquals(1, server.getConnections());
    assertEquals(1, server.count("EHLO sender-example.com"));
    assertEquals(3, server.count("RCPT TO:"));
    assertEquals(3, server.count("RSET"));
    assertEquals(1, server.count("QUIT"));
    assertTrue(server.getCommands().contains("MAIL FROM:<check@sender-example.com>"));
  }

  @Test
  void resultsArePerAddressCached() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server.reply("known@example.com", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      for (int i = 0; i < 5; i++) {
        assertEquals(MailValidationStatus.VALID, validator.validate("known@example.com").status());
      }
    }
    assertEquals(1, server.count("RCPT TO:"));
  }

  @Test
  void nextMailServerIsTriedWhenOneCannotBeReached() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(CLOSED_HOST, OPEN_HOST)));
    server.reply("known@example.com", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.VALID, validator.validate("known@example.com").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("other@example.com").status());
      assertFalse(validator.isSmtpBlocked());
    }
    assertEquals(1, server.getConnections());
  }

  @Test
  void mailboxCheckStopsWhenPortIsBlocked() {
    for (String domain : List.of("one-example.com", "two-example.com", "three-example.com")) {
      dns.put(domain, MailDomainLookup.hosts(List.of(CLOSED_HOST)));
    }
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server.reply("known@example.com", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.UNKNOWN, validator.validate("a@one-example.com").status());
      assertEquals(MailValidationStatus.UNKNOWN, validator.validate("a@two-example.com").status());
      assertFalse(validator.isSmtpBlocked());
      assertEquals(
          MailValidationStatus.UNKNOWN, validator.validate("a@three-example.com").status());
      assertTrue(validator.isSmtpBlocked());

      // From now on, no connection is attempted, not even to a server that would answer.
      MailValidationResult skipped = validator.validate("known@example.com");
      assertEquals(MailValidationStatus.UNKNOWN, skipped.status());
      assertTrue(skipped.message().contains("port 25"), skipped.message());
      // The format and the domain are still checked.
      assertEquals(MailValidationStatus.INVALID, validator.validate("a@gone-example.com").status());
      assertEquals(MailValidationStatus.INVALID, validator.validate("not an address").status());
    }
    assertEquals(0, server.getConnections());
  }

  @Test
  void unreachableDomainsDoNotBlockOnceAConnectionWorked() {
    for (String domain : List.of("one-example.com", "two-example.com", "three-example.com")) {
      dns.put(domain, MailDomainLookup.hosts(List.of(CLOSED_HOST)));
    }
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server.reply("known@example.com", "250 OK").reply("second@example.com", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.VALID, validator.validate("known@example.com").status());
      validator.validate("a@one-example.com");
      validator.validate("a@two-example.com");
      validator.validate("a@three-example.com");
      assertFalse(validator.isSmtpBlocked());
      assertEquals(MailValidationStatus.VALID, validator.validate("second@example.com").status());
    }
  }

  @Test
  void fixedServerSkipsTheDomainLookup() {
    server.reply("known@internal-example.org", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      String fixed = OPEN_HOST + ":" + server.getPort();
      assertEquals(
          MailValidationStatus.VALID,
          validator.validate("known@internal-example.org", fixed).status());
      assertEquals(
          MailValidationStatus.INVALID,
          validator.validate("nobody@internal-example.org", fixed).status());
    }
    assertTrue(lookups.isEmpty());
  }

  @Test
  void rejectedSenderGivesUnknown() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server.mailFromReply("553 5.7.1 Sender not allowed");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      MailValidationResult result = validator.validate("known@example.com");
      assertEquals(MailValidationStatus.UNKNOWN, result.status());
      assertTrue(result.message().contains("553"), result.message());
    }
  }

  @Test
  void refusedSessionIsNotRetriedForEachAddress() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server.greeting("554 5.7.1 No service for you");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.UNKNOWN, validator.validate("a@example.com").status());
      assertEquals(MailValidationStatus.UNKNOWN, validator.validate("b@example.com").status());
      assertFalse(validator.isSmtpBlocked());
    }
    assertEquals(1, server.getConnections());
  }

  @Test
  void closedSessionIsReopened() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    server
        .closeAfterEachRecipient()
        .reply("a@example.com", "250 OK")
        .reply("b@example.com", "250 OK");

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      assertEquals(MailValidationStatus.VALID, validator.validate("a@example.com").status());
      assertEquals(MailValidationStatus.VALID, validator.validate("b@example.com").status());
    }
    assertEquals(2, server.getConnections());
  }

  @Test
  void newSessionAfterTheRecipientLimit() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));

    try (MailAddressValidator validator = validator(MailValidationLevel.MAILBOX)) {
      for (int i = 0; i <= MailAddressValidator.MAX_RECIPIENTS_PER_SESSION; i++) {
        validator.validate("user" + i + "@example.com");
      }
    }
    assertEquals(2, server.getConnections());
  }

  @Test
  void explicitHeloNameAndNullSender() {
    dns.put("example.com", MailDomainLookup.hosts(List.of(OPEN_HOST)));
    try (MailAddressValidator validator =
        new MailAddressValidator(
            log,
            MailValidationLevel.MAILBOX,
            "",
            "client.example.net",
            2000,
            this::lookup,
            server.getPort())) {
      validator.validate("a@example.com");
    }
    assertEquals(1, server.count("EHLO client.example.net"));
    assertTrue(server.getCommands().contains("MAIL FROM:<>"));
  }

  @Test
  void settingsThatWouldInjectCommandsAreRefused() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new MailAddressValidator(
                log, MailValidationLevel.MAILBOX, "a@b.c\r\nRCPT TO:<x@y.z>", "", 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new MailAddressValidator(log, MailValidationLevel.MAILBOX, "", "host name", 0));
  }

  @Test
  void unknownMapsToTheConfiguredResult() {
    MailValidationResult unknown = MailValidationResult.unknown("no answer");
    assertFalse(unknown.isValid(false));
    assertTrue(unknown.isValid(true));
    assertTrue(MailValidationResult.valid().isValid(false));
    assertFalse(MailValidationResult.invalid("no").isValid(true));
  }

  @Test
  void parsesServerAddresses() {
    assertEquals(
        new ServerAddress("mx.example.com", 25), ServerAddress.parse("mx.example.com", 25));
    assertEquals(
        new ServerAddress("mx.example.com", 2525),
        ServerAddress.parse(" mx.example.com:2525 ", 25));
    assertEquals(
        new ServerAddress("mx.example.com", 25), ServerAddress.parse("mx.example.com:x", 25));
    assertEquals(new ServerAddress("2001:db8::1", 25), ServerAddress.parse("2001:db8::1", 25));
    assertEquals(
        new ServerAddress("2001:db8::1", 587), ServerAddress.parse("[2001:db8::1]:587", 25));
    assertEquals("[2001:db8::1]:25", new ServerAddress("2001:db8::1", 25).key());
  }
}
