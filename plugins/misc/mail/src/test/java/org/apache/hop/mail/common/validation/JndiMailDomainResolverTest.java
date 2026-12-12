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
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.mail.common.validation.JndiMailDomainResolver.MxRecord;
import org.junit.jupiter.api.Test;

class JndiMailDomainResolverTest {

  @Test
  void parsesMxRecords() {
    // JNDI returns "preference host", the host usually with the root dot.
    assertEquals(
        new MxRecord(40, "alt4.gmail-smtp-in.l.google.com"),
        JndiMailDomainResolver.parseMxRecord("40 alt4.gmail-smtp-in.l.google.com."));
    assertEquals(
        new MxRecord(10, "mail.example.com"),
        JndiMailDomainResolver.parseMxRecord("10 mail.example.com"));
    assertEquals(
        new MxRecord(5, "mail.example.com"),
        JndiMailDomainResolver.parseMxRecord("  5   mail.example.com.  "));
  }

  @Test
  void nullMxMeansNoMailServer() {
    // RFC 7505: "0 ." says the domain accepts no mail.
    assertNull(JndiMailDomainResolver.parseMxRecord("0 ."));
  }

  @Test
  void ignoresValuesThatAreNotMxRecords() {
    assertNull(JndiMailDomainResolver.parseMxRecord(null));
    assertNull(JndiMailDomainResolver.parseMxRecord(""));
    assertNull(JndiMailDomainResolver.parseMxRecord("mail.example.com."));
    assertNull(JndiMailDomainResolver.parseMxRecord("ten mail.example.com."));
  }
}
