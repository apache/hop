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

import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/** How far an email address is checked. Each level includes the checks of the levels above it. */
public enum MailValidationLevel implements IEnumHasCodeAndDescription {
  /** Only the format of the address. */
  SYNTAX,

  /** The format, and that the domain exists and can receive mail (MX, A or AAAA record). */
  DOMAIN,

  /** The format, the domain, and an SMTP RCPT TO probe of the mailbox on port 25. */
  MAILBOX;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(MailValidationLevel.class, "MailValidationLevel." + name());
  }
}
