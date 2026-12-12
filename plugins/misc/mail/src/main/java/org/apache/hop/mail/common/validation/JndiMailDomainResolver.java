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

import java.net.IDN;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Hashtable;
import java.util.List;
import javax.naming.Context;
import javax.naming.NameNotFoundException;
import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.directory.DirContext;
import javax.naming.directory.InitialDirContext;

/**
 * Looks up mail servers with the JDK's JNDI DNS provider, using the resolvers the operating system
 * is configured with.
 *
 * <p>Follows RFC 5321 section 5.1: the MX records, most preferred first; without MX records, the
 * domain itself when it has an A or AAAA record. A null MX (RFC 7505) means the domain accepts no
 * mail.
 */
public class JndiMailDomainResolver implements IMailDomainResolver {

  private static final String DNS_CONTEXT_FACTORY = "com.sun.jndi.dns.DnsContextFactory";

  /** First DNS timeout in milliseconds. The JDK doubles it for each retry. */
  private static final String DNS_TIMEOUT_MS = "2000";

  private static final String DNS_RETRIES = "2";

  @Override
  public MailDomainLookup lookup(String domain) {
    String asciiDomain;
    try {
      asciiDomain = IDN.toASCII(domain);
    } catch (IllegalArgumentException e) {
      return MailDomainLookup.noDomain();
    }

    Hashtable<String, String> environment = new Hashtable<>();
    environment.put(Context.INITIAL_CONTEXT_FACTORY, DNS_CONTEXT_FACTORY);
    environment.put("com.sun.jndi.dns.timeout.initial", DNS_TIMEOUT_MS);
    environment.put("com.sun.jndi.dns.timeout.retries", DNS_RETRIES);

    DirContext context = null;
    try {
      context = new InitialDirContext(environment);
      Attribute mx = context.getAttributes(asciiDomain, new String[] {"MX"}).get("MX");
      if (mx != null && mx.size() > 0) {
        List<String> hosts = parseMxRecords(mx);
        return hosts.isEmpty() ? MailDomainLookup.noMail() : MailDomainLookup.hosts(hosts);
      }

      // No MX record: the domain itself is the mail server if it has an address.
      Attributes addresses = context.getAttributes(asciiDomain, new String[] {"A", "AAAA"});
      if (addresses.size() > 0) {
        return MailDomainLookup.hosts(List.of(asciiDomain));
      }
      return MailDomainLookup.noMail();
    } catch (NameNotFoundException e) {
      return MailDomainLookup.noDomain();
    } catch (NamingException e) {
      return MailDomainLookup.error(e.getExplanation() == null ? e.toString() : e.getExplanation());
    } finally {
      if (context != null) {
        try {
          context.close();
        } catch (NamingException e) {
          // Nothing to do: the lookup is finished.
        }
      }
    }
  }

  private static List<String> parseMxRecords(Attribute mx) throws NamingException {
    List<MxRecord> records = new ArrayList<>();
    NamingEnumeration<?> values = mx.getAll();
    while (values.hasMore()) {
      MxRecord record = parseMxRecord(String.valueOf(values.next()));
      if (record != null) {
        records.add(record);
      }
    }
    // Equal preferences keep the order DNS gave them in.
    records.sort(Comparator.comparingInt(MxRecord::preference));
    return records.stream().map(MxRecord::host).toList();
  }

  /**
   * Parses an MX record value as the JNDI DNS provider returns it: {@code "<preference> <host>"},
   * the host usually ending in the root dot.
   *
   * @return the record, or null for a null MX ({@code "0 ."}) or a value that cannot be parsed
   */
  static MxRecord parseMxRecord(String value) {
    if (value == null) {
      return null;
    }
    String[] parts = value.trim().split("\\s+");
    if (parts.length != 2) {
      return null;
    }
    int preference;
    try {
      preference = Integer.parseInt(parts[0]);
    } catch (NumberFormatException e) {
      return null;
    }
    String host = parts[1];
    if (host.endsWith(".")) {
      host = host.substring(0, host.length() - 1);
    }
    if (host.isEmpty()) {
      return null;
    }
    return new MxRecord(preference, host);
  }

  record MxRecord(int preference, String host) {}
}
