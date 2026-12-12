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

import java.util.List;

/**
 * What DNS says about the mail servers of a domain.
 *
 * @param outcome the kind of answer
 * @param hosts the mail servers to try, most preferred first; empty unless the outcome is {@link
 *     Outcome#HOSTS}
 * @param message the DNS error, for {@link Outcome#ERROR}
 */
public record MailDomainLookup(Outcome outcome, List<String> hosts, String message) {

  public enum Outcome {
    /** The domain has mail servers. */
    HOSTS,
    /** The domain does not exist. */
    NO_DOMAIN,
    /** The domain exists but accepts no mail: a null MX, or no MX, A or AAAA record. */
    NO_MAIL,
    /** DNS gave no usable answer (timeout, server failure). */
    ERROR
  }

  public static MailDomainLookup hosts(List<String> hosts) {
    return new MailDomainLookup(Outcome.HOSTS, List.copyOf(hosts), null);
  }

  public static MailDomainLookup noDomain() {
    return new MailDomainLookup(Outcome.NO_DOMAIN, List.of(), null);
  }

  public static MailDomainLookup noMail() {
    return new MailDomainLookup(Outcome.NO_MAIL, List.of(), null);
  }

  public static MailDomainLookup error(String message) {
    return new MailDomainLookup(Outcome.ERROR, List.of(), message);
  }
}
